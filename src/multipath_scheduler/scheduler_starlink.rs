// src/multipath_scheduler/scheduler_starlink.rs

use std::env;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use crate::connection::path::PathMap;
use crate::connection::space::{PacketNumSpaceMap, SentPacket};
use crate::connection::stream::StreamMap;
use crate::multipath_scheduler::{MultipathScheduler, RedundantScheduler};
use crate::{MultipathConfig, Result};

/// Starlink の接続再構成が発生する「毎分の秒数」（ミリ秒表記）
const RECONFIG_TARGETS_MS: [i64; 4] = [12_000, 27_000, 42_000, 57_000];
const ONE_MINUTE_MS: i64 = 60_000;

/// デフォルトの同時送信マージン（ミリ秒）
/// 例: 12秒に対して 11.7秒〜12.5秒 の計800ms間を冗長送信にする場合
const DEFAULT_PRE_MARGIN_MS: u64 = 300;
const DEFAULT_POST_MARGIN_MS: u64 = 500;

/// 通常時に優先するパス ID（衛星回線で最初に確立したパス = 0 を想定）
const DEFAULT_PRIMARY_PATH_ID: usize = 0;

/// Starlink 接続再構成タイミング連動・ハイブリッド冗長スケジューラ
pub struct StarlinkRedundantScheduler {
    /// 冗長送信（パケット複製・同時送信）を委譲するスケジューラ
    redundant: RedundantScheduler,
    /// 再構成時刻の「前」に冗長送信を開始する幅 (ms)
    pre_margin_ms: u64,
    /// 再構成時刻の「後」に冗長送信を継続する幅 (ms)
    post_margin_ms: u64,
    /// 通常時に優先して使用するパス ID（衛星回線側）
    primary_path_id: usize,
    /// 直近の on_select が冗長ウィンドウ内だったか（on_sent との整合用）
    in_redundant_window: bool,
}

impl StarlinkRedundantScheduler {
    pub fn new(conf: &MultipathConfig) -> Self {
        // 環境変数があれば優先し、未指定ならデフォルト定数を使用
        let pre_margin_ms = Self::read_env_u64("TQUIC_STARLINK_PRE_MS", DEFAULT_PRE_MARGIN_MS);
        let post_margin_ms = Self::read_env_u64("TQUIC_STARLINK_POST_MS", DEFAULT_POST_MARGIN_MS);
        let primary_path_id =
            Self::read_env_u64("TQUIC_STARLINK_PRIMARY_PID", DEFAULT_PRIMARY_PATH_ID as u64)
                as usize;

        Self {
            redundant: RedundantScheduler::new(conf),
            pre_margin_ms,
            post_margin_ms,
            primary_path_id,
            in_redundant_window: false,
        }
    }

    /// コード内から直接マージンを変更するためのセッター
    pub fn set_margins_ms(&mut self, pre_margin_ms: u64, post_margin_ms: u64) {
        self.pre_margin_ms = pre_margin_ms;
        self.post_margin_ms = post_margin_ms;
    }

    fn read_env_u64(key: &str, default: u64) -> u64 {
        env::var(key)
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(default)
    }

    /// 現在時刻（UNIX 時刻）が再構成の同時送信ウィンドウ内か判定する
    fn is_in_reconfig_window(&self) -> bool {
        let now_ms = match SystemTime::now().duration_since(UNIX_EPOCH) {
            Ok(d) => d.as_millis() as i64,
            Err(_) => return false,
        };
        Self::check_window_at(now_ms, self.pre_margin_ms, self.post_margin_ms)
    }

    /// 任意の UNIX 時刻 (ms) に対するウィンドウ判定（テスト容易性のため分離）
    fn check_window_at(unix_ms: i64, pre_margin_ms: u64, post_margin_ms: u64) -> bool {
        let ms_in_minute = unix_ms.rem_euclid(ONE_MINUTE_MS);
        let pre = pre_margin_ms as i64;
        let post = post_margin_ms as i64;

        for &target_ms in &RECONFIG_TARGETS_MS {
            // 60秒境界をまたいでも正しく判定できるよう符号付き円環差分を計算
            let mut delta = ms_in_minute - target_ms;
            if delta > ONE_MINUTE_MS / 2 {
                delta -= ONE_MINUTE_MS;
            } else if delta < -(ONE_MINUTE_MS / 2) {
                delta += ONE_MINUTE_MS;
            }

            if delta >= -pre && delta <= post {
                return true;
            }
        }
        false
    }

/// 通常時のパス選択：
    /// プライマリパス（path0）が active である限り path0 のみを使用する。
    /// path0 が一時的に CWND 制限 (!can_send) でも path1 へ溢れさせず Error::Done を返す。
    /// path0 自体が非アクティブ（切断・未検証等）な場合のみ他パスへフォールバックする。
    fn select_primary_or_fallback(&self, paths: &mut PathMap) -> Result<usize> {
        let mut primary_active = false;
        let mut fallback_pid = None;

        for (pid, path) in paths.iter_mut() {
            if pid == self.primary_path_id {
                if path.active() {
                    primary_active = true;
                    if path.recovery.can_send() {
                        return Ok(pid);
                    }
                }
                continue;
            }

            if fallback_pid.is_none() && path.active() && path.recovery.can_send() {
                fallback_pid = Some(pid);
            }
        }

        // プライマリパスが生存中なら、CWND 回復待ちでも path1 には流さない
        if primary_active {
            return Err(crate::Error::Done);
        }

        // プライマリパスが非アクティブ（障害・切断等）の場合のみフォールバック
        if let Some(pid) = fallback_pid {
            return Ok(pid);
        }

        Err(crate::Error::Done)
    }
}

impl MultipathScheduler for StarlinkRedundantScheduler {
    fn on_select(
        &mut self,
        paths: &mut PathMap,
        spaces: &mut PacketNumSpaceMap,
        streams: &mut StreamMap,
    ) -> Result<usize> {
        self.in_redundant_window = self.is_in_reconfig_window();

        if self.in_redundant_window {
            // 再構成ウィンドウ内：RedundantScheduler と同様にパスを選択
            self.redundant.on_select(paths, spaces, streams)
        } else {
            // 通常時：衛星パスを優先選択（必要なら MinRttScheduler::on_select への委譲に変更可）
            self.select_primary_or_fallback(paths)
        }
    }

    fn on_sent(
        &mut self,
        packet: &SentPacket,
        now: Instant,
        path_id: usize,
        paths: &mut PathMap,
        spaces: &mut PacketNumSpaceMap,
        streams: &mut StreamMap,
    ) {
        // on_select 時点のウィンドウ判定と厳密に一致させて複製する
        if self.in_redundant_window {
            self.redundant
                .on_sent(packet, now, path_id, paths, spaces, streams);
        }
    }

    fn on_path_updated(&mut self, paths: &mut PathMap, event: crate::multipath_scheduler::PathEvent) {
        self.redundant.on_path_updated(paths, event);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_reconfig_window_boundaries() {
        let pre = 300;
        let post = 500;

        // 12秒前後: 11,700ms 〜 12,500ms が true
        assert!(!StarlinkRedundantScheduler::check_window_at(11_699, pre, post));
        assert!(StarlinkRedundantScheduler::check_window_at(11_700, pre, post));
        assert!(StarlinkRedundantScheduler::check_window_at(12_000, pre, post));
        assert!(StarlinkRedundantScheduler::check_window_at(12_500, pre, post));
        assert!(!StarlinkRedundantScheduler::check_window_at(12_501, pre, post));

        // 27秒, 42秒, 57秒
        assert!(StarlinkRedundantScheduler::check_window_at(27_000, pre, post));
        assert!(StarlinkRedundantScheduler::check_window_at(42_000, pre, post));
        assert!(StarlinkRedundantScheduler::check_window_at(57_000, pre, post));

        // 通常時間帯
        assert!(!StarlinkRedundantScheduler::check_window_at(20_000, pre, post));
    }
}
