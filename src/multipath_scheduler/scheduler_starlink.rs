// src/multipath_scheduler/scheduler_starlink.rs

use crate::connection::space::BufferType;
use crate::frame::Frame;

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

/// 4G 回線を RRC_IDLE から事前起床させる時刻（再構成の何 ms 前か）
const DEFAULT_WARMUP_LEAD_MS: u64 = 2_000;
/// 事前起床用パケットを許容する最大ウィンドウ幅（取りこぼし防止の上限）
const WARMUP_MAX_DURATION_MS: u64 = 100;

/// 通常時にプライマリパス異常（長期瞬断）とみなして 4G へ退避する連続 PTO 回数
const DEFAULT_PRIMARY_STALL_PTO: usize = 2;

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
    /// 事前起床のリードタイム (ms)
    warmup_lead_ms: u64,
    /// 最後に事前起床 PING を予約した 15 秒スロット識別子
    last_warmup_slot: Option<i64>,
    /// 通常時に 4G へ緊急フォールバックする連続 PTO 閾値
    primary_stall_pto: usize,
}

impl StarlinkRedundantScheduler {
    pub fn new(conf: &MultipathConfig) -> Self {
        let pre_margin_ms = Self::read_env_u64("TQUIC_STARLINK_PRE_MS", DEFAULT_PRE_MARGIN_MS);
        let post_margin_ms = Self::read_env_u64("TQUIC_STARLINK_POST_MS", DEFAULT_POST_MARGIN_MS);
        let primary_path_id =
            Self::read_env_u64("TQUIC_STARLINK_PRIMARY_PID", DEFAULT_PRIMARY_PATH_ID as u64)
                as usize;
        let warmup_lead_ms =
            Self::read_env_u64("TQUIC_STARLINK_WARMUP_MS", DEFAULT_WARMUP_LEAD_MS);
        let primary_stall_pto = Self::read_env_u64(
            "TQUIC_STARLINK_STALL_PTO",
            DEFAULT_PRIMARY_STALL_PTO as u64,
        ) as usize;

        Self {
            redundant: RedundantScheduler::new(conf),
            pre_margin_ms,
            post_margin_ms,
            primary_path_id,
            in_redundant_window: false,
            warmup_lead_ms,
            last_warmup_slot: None,
            primary_stall_pto,
        }
    }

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

    fn is_in_reconfig_window(&self) -> bool {
        let now_ms = match SystemTime::now().duration_since(UNIX_EPOCH) {
            Ok(d) => d.as_millis() as i64,
            Err(_) => return false,
        };
        Self::check_window_at(now_ms, self.pre_margin_ms, self.post_margin_ms)
    }

    fn check_window_at(unix_ms: i64, pre_margin_ms: u64, post_margin_ms: u64) -> bool {
        let ms_in_minute = unix_ms.rem_euclid(ONE_MINUTE_MS);
        let pre = pre_margin_ms as i64;
        let post = post_margin_ms as i64;

        for &target_ms in &RECONFIG_TARGETS_MS {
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

    /// 現在時刻が「再構成の warmup_lead_ms 前」の事前起床タイミングならスロット識別子を返す
    fn current_warmup_slot(&self) -> Option<i64> {
        if self.warmup_lead_ms == 0 {
            return None;
        }
        let now_ms = SystemTime::now().duration_since(UNIX_EPOCH).ok()?.as_millis() as i64;
        let minute_idx = now_ms.div_euclid(ONE_MINUTE_MS);
        let ms_in_minute = now_ms.rem_euclid(ONE_MINUTE_MS);

        let start = -(self.warmup_lead_ms as i64);
        let end = start + (WARMUP_MAX_DURATION_MS as i64);

        for (idx, &target_ms) in RECONFIG_TARGETS_MS.iter().enumerate() {
            let mut delta = ms_in_minute - target_ms;
            let mut slot_min = minute_idx;
            if delta > ONE_MINUTE_MS / 2 {
                delta -= ONE_MINUTE_MS;
                slot_min += 1;
            } else if delta < -(ONE_MINUTE_MS / 2) {
                delta += ONE_MINUTE_MS;
                slot_min -= 1;
            }

            if delta >= start && delta <= end {
                return Some(slot_min * 4 + idx as i64);
            }
        }
        None
    }

    /// 通常時のパス選択：
    /// - プライマリパス（path0）が健全（active かつ連続 PTO が閾値未満）な限り path0 のみを使用
    /// - path0 が一時的に CWND 満杯 (!can_send) でも 4G へ溢れさせず Error::Done を返す
    /// - path0 が非アクティブ、または連続 PTO >= primary_stall_pto（実遮断中）のときだけ 4G へ緊急フォールバック
    fn select_primary_or_fallback(&self, paths: &mut PathMap) -> Result<usize> {
        let mut primary_healthy = false;
        let mut fallback_pid = None;

        for (pid, path) in paths.iter_mut() {
            if pid == self.primary_path_id {
                if path.active() {
                    let is_stalled = path.recovery.pto_count() >= self.primary_stall_pto;
                    if !is_stalled {
                        primary_healthy = true;
                        if path.recovery.can_send() {
                            return Ok(pid);
                        }
                    }
                }
                continue;
            }

            if fallback_pid.is_none() && path.active() && path.recovery.can_send() {
                fallback_pid = Some(pid);
            }
        }

        // プライマリが健全なら CWND 回復待ちでも 4G へは流さない
        if primary_healthy {
            return Err(crate::Error::Done);
        }

        // プライマリが非アクティブ、または連続 PTO でストール中なら 4G へ退避
        // （Starlink 復旧時に ACK を 1 発受け取ると pto_count=0 にリセットされ自動で Starlink へ戻る）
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
        _streams: &mut StreamMap,
    ) -> Result<usize> {
        self.in_redundant_window = self.is_in_reconfig_window();

        if self.in_redundant_window {
            // 4G 側に最新の複製フレームが 1 パケット積まれていれば、即座に 4G で送り切る
            for (pid, path) in paths.iter_mut() {
                if pid == self.primary_path_id || !path.active() || !path.recovery.can_send() {
                    continue;
                }
                if let Some(space) = spaces.get(path.space_id) {
                    if space.need_send_buffered_frames() {
                        return Ok(pid);
                    }
                }
            }
            // それ以外は Starlink(path0) を優先し、path0 ストール時のみフォールバック
            return self.select_primary_or_fallback(paths);
        }

        // 再構成の約2秒前: 4Gパスへ STREAM を含まない PING 単体パケットを 1 発だけ送信して事前起床させる
        if let Some(slot) = self.current_warmup_slot() {
            if self.last_warmup_slot != Some(slot) {
                for (pid, path) in paths.iter_mut() {
                    if pid != self.primary_path_id && path.active() && path.recovery.can_send() {
                        path.need_send_ping = true;
                        self.last_warmup_slot = Some(slot);
                        return Ok(pid);
                    }
                }
            }
        }

        self.select_primary_or_fallback(paths)
    }

    fn on_sent(
        &mut self,
        packet: &SentPacket,
        _now: Instant,
        path_id: usize,
        paths: &mut PathMap,
        spaces: &mut PacketNumSpaceMap,
        _streams: &mut StreamMap,
    ) {
        if !self.in_redundant_window || packet.buffer_flags.has_buffered() {
            return;
        }

        // 4G(非プライマリ)の buffered キューが空かつ送信可能なときだけ最新 1 パケットを複製する
        // （BBR の 200Mbps 送信で 4G 側バッファに数千パケットが溢れるのを防止）
        for (pid, path) in paths.iter_mut() {
            if pid == path_id || !path.active() || !path.recovery.can_send() {
                continue;
            }
            let space = match spaces.get_mut(path.space_id) {
                Some(space) => space,
                None => continue,
            };
            if space.need_send_buffered_frames() {
                continue;
            }
            for frame in &packet.frames {
                if let Frame::Stream { .. } = frame {
                    space.buffered.push_back(frame.clone(), BufferType::High);
                }
            }
        }
    }

    fn on_path_updated(
        &mut self,
        paths: &mut PathMap,
        event: crate::multipath_scheduler::PathEvent,
    ) {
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

        assert!(!StarlinkRedundantScheduler::check_window_at(11_699, pre, post));
        assert!(StarlinkRedundantScheduler::check_window_at(11_700, pre, post));
        assert!(StarlinkRedundantScheduler::check_window_at(12_000, pre, post));
        assert!(StarlinkRedundantScheduler::check_window_at(12_500, pre, post));
        assert!(!StarlinkRedundantScheduler::check_window_at(12_501, pre, post));

        assert!(StarlinkRedundantScheduler::check_window_at(27_000, pre, post));
        assert!(StarlinkRedundantScheduler::check_window_at(42_000, pre, post));
        assert!(StarlinkRedundantScheduler::check_window_at(57_000, pre, post));

        assert!(!StarlinkRedundantScheduler::check_window_at(20_000, pre, post));
    }
}