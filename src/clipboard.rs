//! Session-scoped native clipboard worker (text and Wayland PNG images). No content is logged.
use crate::clipboard_rich::{dib_to_png, ClipboardItem, MAX_IMAGE_PNG, MAX_IMAGE_WIRE};
use tokio::sync::watch;

// Keep worst-case UTF-16 plus protobuf framing below webrtc0.10's65535-byte reader.
pub const MAX_TEXT: usize = 30 * 1024;
const PNG_SIGNATURE: &[u8; 8] = b"\x89PNG\r\n\x1a\n";

pub struct ClipboardBridge {
    pub incoming: watch::Sender<Option<ClipboardItem>>,
    pub outgoing: watch::Receiver<Option<ClipboardItem>>,
    pub ready: tokio::sync::oneshot::Receiver<bool>,
}

/// The inbound sink pair shared by every clipboard receive branch: the bridge sender once
/// the worker is up, plus the newest item held while it is still starting.
pub type SinkState = (Option<watch::Sender<Option<ClipboardItem>>>, Option<ClipboardItem>);

/// Deliver inbound clipboard content to the bridge, or hold the newest copy under the same lock
/// so content arriving before the bridge publishes its sink (rich offer answered early, first
/// desktop copy while the worker starts) is replayed at ready instead of dropped.
pub fn deliver_or_hold(state: &std::sync::Mutex<SinkState>, item: ClipboardItem) {
    let (kind, len) = match &item {
        ClipboardItem::Text(t) => ("text", t.len()),
        ClipboardItem::ImagePng(b) => ("image", b.len()),
    };
    let mut state = state.lock().unwrap();
    match state.0.clone() {
        Some(sink) => {
            log::info!("Native clipboard {kind} received: bytes={len}");
            drop(state);
            sink.send_replace(Some(item));
        }
        None => {
            log::info!("Native clipboard {kind} held for bridge: bytes={len}");
            state.1 = Some(item);
        }
    }
}

#[cfg(test)]
mod sink_tests {
    use super::{deliver_or_hold, ClipboardItem};
    #[test] fn text_before_the_bridge_is_ready_is_held_and_newest_copy_wins() {
        let state = std::sync::Mutex::new((None, None));
        deliver_or_hold(&state, ClipboardItem::Text("older".into()));
        deliver_or_hold(&state, ClipboardItem::Text("newer".into()));
        assert_eq!(state.lock().unwrap().1, Some(ClipboardItem::Text("newer".into())));
    }
}

#[cfg(target_os = "linux")]
extern "C" {
    fn clipboard_open(display: *const libc::c_char) -> *mut libc::c_void;
    fn clipboard_set(handle: *mut libc::c_void, text: *const u8, length: usize) -> libc::c_int;
    fn clipboard_poll(handle: *mut libc::c_void, out: *mut u8, capacity: usize) -> libc::c_int;
    fn clipboard_close(handle: *mut libc::c_void);
}

pub fn start(display: String) -> ClipboardBridge {
    if display == "wayland:native" { return start_wayland(); }
    if display == "wayland:portal" || display.starts_with("kms:") {
        let (incoming,_)=watch::channel(None);let (_,outgoing)=watch::channel(None);
        let (sender,ready)=tokio::sync::oneshot::channel();let _=sender.send(false);
        return ClipboardBridge {incoming,outgoing,ready};
    }
    let (incoming, mut input) = watch::channel::<Option<ClipboardItem>>(None);
    let (output, outgoing) = watch::channel(None);
    let (ready_tx, ready) = tokio::sync::oneshot::channel();
    #[cfg(target_os = "linux")]
    tokio::task::spawn_blocking(move || {
        let Ok(display) = std::ffi::CString::new(display) else {
            let _ = ready_tx.send(false); return;
        };
        let handle = unsafe { clipboard_open(display.as_ptr()) };
        if handle.is_null() { let _ = ready_tx.send(false); return; }
        let _ = ready_tx.send(true);
        let mut buffer = vec![0; MAX_TEXT];
        while !output.is_closed() && input.has_changed().is_ok() {
            if input.has_changed().unwrap_or(false) {
                let item = input.borrow_and_update().clone();
                if let Some(ClipboardItem::Text(text)) = item {
                    if text.len() <= MAX_TEXT {
                        let result = unsafe { clipboard_set(handle, text.as_ptr(), text.len()) };
                        if result != 0 { log::warn!("Native clipboard ownership failed"); }
                    }
                }
            }
            let length = unsafe { clipboard_poll(handle, buffer.as_mut_ptr(), buffer.len()) };
            if length >= 0 {
                if let Ok(text) = std::str::from_utf8(&buffer[..length as usize]) {
                    output.send_replace(Some(ClipboardItem::Text(text.to_owned())));
                }
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        unsafe { clipboard_close(handle) };
    });
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (display, input, output);
        let _ = ready_tx.send(false);
    }
    ClipboardBridge { incoming, outgoing, ready }
}

async fn read_wayland_clipboard() -> Option<ClipboardItem> {
    use std::process::Stdio;
    use tokio::io::AsyncReadExt;

    let list_out = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        tokio::process::Command::new("wl-paste")
            .arg("--list-types")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .output(),
    )
    .await
    .ok()?
    .ok()?;
    if !list_out.status.success() { return None; }
    let types_str = std::str::from_utf8(&list_out.stdout).ok()?;
    let types: Vec<&str> = types_str.lines().map(str::trim).filter(|l| !l.is_empty()).collect();

    let has_text = types.iter().any(|t| {
        *t == "text/plain"
            || t.starts_with("text/plain;")
            || *t == "UTF8_STRING"
            || *t == "STRING"
            || *t == "TEXT"
    });
    if has_text {
        let read = async {
            let mut child = tokio::process::Command::new("wl-paste")
                .args(["--no-newline", "--type", "text"])
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .kill_on_drop(true)
                .spawn()
                .ok()?;
            let mut bytes = Vec::new();
            child.stdout.take()?.take((MAX_TEXT + 1) as u64).read_to_end(&mut bytes).await.ok()?;
            if bytes.len() > MAX_TEXT { return None; }
            if !child.wait().await.ok()?.success() { return None; }
            String::from_utf8(bytes).ok().map(ClipboardItem::Text)
        };
        return tokio::time::timeout(std::time::Duration::from_secs(2), read).await.ok().flatten();
    }

    if types.iter().any(|t| t.eq_ignore_ascii_case("image/png")) {
        let read = async {
            let mut child = tokio::process::Command::new("wl-paste")
                .args(["--type", "image/png"])
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .kill_on_drop(true)
                .spawn()
                .ok()?;
            let mut bytes = Vec::new();
            child.stdout.take()?.take((MAX_IMAGE_PNG + 1) as u64).read_to_end(&mut bytes).await.ok()?;
            if bytes.len() > MAX_IMAGE_PNG || !bytes.starts_with(PNG_SIGNATURE) { return None; }
            if !child.wait().await.ok()?.success() { return None; }
            Some(ClipboardItem::ImagePng(bytes))
        };
        return tokio::time::timeout(std::time::Duration::from_secs(5), read).await.ok().flatten();
    }

    if types.iter().any(|t| t.eq_ignore_ascii_case("image/bmp")) {
        let read = async {
            let mut child = tokio::process::Command::new("wl-paste")
                .args(["--type", "image/bmp"])
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .kill_on_drop(true)
                .spawn()
                .ok()?;
            let mut bytes = Vec::new();
            child.stdout.take()?.take((MAX_IMAGE_WIRE + 15) as u64).read_to_end(&mut bytes).await.ok()?;
            if bytes.len() <= 54 || &bytes[0..2] != b"BM" { return None; }
            if !child.wait().await.ok()?.success() { return None; }
            dib_to_png(&bytes[14..]).ok().map(ClipboardItem::ImagePng)
        };
        return tokio::time::timeout(std::time::Duration::from_secs(5), read).await.ok().flatten();
    }

    None
}

fn spawn_wayland_watch() -> Option<(tokio::process::Child, tokio::io::Lines<tokio::io::BufReader<tokio::process::ChildStdout>>)> {
    use std::process::Stdio;
    use tokio::io::AsyncBufReadExt;
    let mut child = tokio::process::Command::new("wl-paste")
        .args(["--watch", "echo", "changed"])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .ok()?;
    let stdout = child.stdout.take()?;
    Some((child, tokio::io::BufReader::new(stdout).lines()))
}

fn start_wayland() -> ClipboardBridge {
    use std::process::Stdio;
    use tokio::io::AsyncWriteExt;
    let (incoming, mut input) = watch::channel::<Option<ClipboardItem>>(None);
    let (output, outgoing) = watch::channel(None);
    let (ready_tx, ready) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        for program in ["wl-copy", "wl-paste"] {
            let result = tokio::time::timeout(
                std::time::Duration::from_secs(2),
                tokio::process::Command::new(program)
                    .arg("--version")
                    .kill_on_drop(true)
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .status(),
            )
            .await;
            if !matches!(result, Ok(Ok(status)) if status.success()) {
                let _ = ready_tx.send(false);
                return;
            }
        }
        let _ = ready_tx.send(true);
        let mut owner: Option<tokio::process::Child> = None;
        let mut last: Option<ClipboardItem> = None;
        let mut watcher = spawn_wayland_watch();
        let mut fallback_tick = tokio::time::interval(std::time::Duration::from_millis(500));
        fallback_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            let has_watcher = watcher.is_some();
            let watch_event = async {
                match watcher.as_mut() {
                    Some((_, lines)) => lines.next_line().await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                _ = output.closed() => break,
                changed = input.changed() => {
                    if changed.is_err() { break; }
                    let item = input.borrow_and_update().clone();
                    let Some(item) = item else { continue; };
                    let (mime, payload): (&str, &[u8]) = match &item {
                        ClipboardItem::Text(text) if text.len() <= MAX_TEXT => ("text/plain;charset=utf-8", text.as_bytes()),
                        ClipboardItem::ImagePng(png) if png.len() <= MAX_IMAGE_PNG && png.starts_with(PNG_SIGNATURE) => ("image/png", png.as_slice()),
                        _ => continue,
                    };
                    if let Some(mut child) = owner.take() { let _ = child.kill().await; }
                    if let Ok(mut child) = tokio::process::Command::new("wl-copy")
                        .args(["--foreground", "--type", mime])
                        .stdin(Stdio::piped())
                        .stdout(Stdio::null())
                        .stderr(Stdio::null())
                        .kill_on_drop(true)
                        .spawn()
                    {
                        if let Some(mut stdin) = child.stdin.take() {
                            let written = tokio::time::timeout(
                                std::time::Duration::from_secs(5),
                                async {
                                    stdin.write_all(payload).await?;
                                    stdin.flush().await
                                },
                            )
                            .await;
                            drop(stdin);
                            if matches!(written, Ok(Ok(()))) { last = Some(item); }
                        }
                        owner = Some(child);
                    }
                },
                line = watch_event => {
                    match line {
                        Ok(Some(_)) => {
                            // Bound both content and duration; never log clipboard data.
                            if let Some(item) = read_wayland_clipboard().await {
                                if last.as_ref() != Some(&item) {
                                    last = Some(item.clone());
                                    output.send_replace(Some(item));
                                }
                            }
                        }
                        _ => {
                            if let Some((mut child, _)) = watcher.take() { let _ = child.kill().await; }
                        }
                    }
                },
                _ = fallback_tick.tick(), if !has_watcher => {
                    watcher = spawn_wayland_watch();
                    if let Some(item) = read_wayland_clipboard().await {
                        if last.as_ref() != Some(&item) {
                            last = Some(item.clone());
                            output.send_replace(Some(item));
                        }
                    }
                },
            }
        }
        if let Some((mut child, _)) = watcher { let _ = child.kill().await; }
        if let Some(mut child) = owner { let _ = child.kill().await; }
    });
    ClipboardBridge { incoming, outgoing, ready }
}

#[cfg(all(test,target_os="linux",feature="wayland"))]
mod wayland_acceptance {
    use super::*;
    use tokio::io::AsyncWriteExt;
    use std::process::Stdio;
    #[tokio::test]
    #[ignore = "requires the isolated uu-hyprland-test desktop"]
    async fn native_clipboard_roundtrip() {
        assert!(std::fs::read_to_string("/proc/sys/kernel/hostname").unwrap().trim()=="uu-hyprland-test",
            "Refusing to alter clipboard outside the isolated test VM");
        assert!(std::env::var_os("WAYLAND_DISPLAY").is_some());
        let mut bridge=start("wayland:native".into());
        assert!(tokio::time::timeout(std::time::Duration::from_secs(3),&mut bridge.ready).await.unwrap().unwrap());
        let incoming="UU Wayland test\n中文 ✓";
        bridge.incoming.send_replace(Some(ClipboardItem::Text(incoming.into())));
        let received=tokio::time::timeout(std::time::Duration::from_secs(3),async {
            loop {
                use tokio::io::AsyncReadExt;
                let mut child=tokio::process::Command::new("wl-paste").args(["--no-newline","--type","text"])
                    .kill_on_drop(true).stdout(Stdio::piped()).stderr(Stdio::null()).spawn().unwrap();
                let mut bytes=Vec::new();
                child.stdout.take().unwrap().take((MAX_TEXT+1) as u64).read_to_end(&mut bytes).await.unwrap();
                if bytes.len()<=MAX_TEXT && child.wait().await.unwrap().success() && bytes==incoming.as_bytes() { break; }
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        }).await;
        assert!(received.is_ok(),"Native clipboard did not receive inbound text");
        let mut owner=tokio::process::Command::new("wl-copy").args(["--foreground","--type","text/plain;charset=utf-8"])
            .stdin(Stdio::piped()).stdout(Stdio::null()).stderr(Stdio::null()).kill_on_drop(true).spawn().unwrap();
        let external="UU native outbound test";
        let mut pipe=owner.stdin.take().unwrap(); pipe.write_all(external.as_bytes()).await.unwrap(); drop(pipe);
        let changed=tokio::time::timeout(std::time::Duration::from_secs(3),async {
            loop {
                bridge.outgoing.changed().await.unwrap();
                if *bridge.outgoing.borrow_and_update()==Some(ClipboardItem::Text(external.into())) { break; }
            }
        }).await;
        assert!(changed.is_ok(),"Bridge did not report native outbound text");
        drop(bridge);
        owner.kill().await.unwrap();
    }
}

/// Portal Clipboard shares the authorized video/input Arc and survives native handle renewal.
pub fn start_portal(session: std::sync::Arc<crate::portal::PortalSession>) -> ClipboardBridge {
    let (incoming,mut input)=watch::channel::<Option<ClipboardItem>>(None);
    let (output,outgoing)=watch::channel(None);
    let (ready_tx,ready)=tokio::sync::oneshot::channel();
    tokio::task::spawn_blocking(move || {
        // GNOME closes the native portal while locked. A desktop connection
        // starts its TEXT channel before CONTROL auto-unlock/capture recovery.
        // Wait for that same Arc to recover instead of permanently disabling
        // clipboard on an already authorized but temporarily closed session.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
        while !session.is_alive() && std::time::Instant::now() < deadline {
            if output.is_closed() || input.has_changed().is_err() { return; }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
        let available=session.clipboard_ready(); let _=ready_tx.send(available);
        if !available { return; }
        let mut last=None; let mut pending=None; let mut deferred=false;
        while !output.is_closed() && input.has_changed().is_ok() {
            if input.has_changed().unwrap_or(false) {
                pending=match input.borrow_and_update().clone() {
                    Some(ClipboardItem::Text(text)) if text.len()<=MAX_TEXT => Some(text),
                    _ => None,
                };
                deferred=false;
            }
            if let Some(text)=pending.as_ref() {
                if session.clipboard_set(text).is_ok() {
                    log::info!("Native clipboard text applied: bytes={}",text.len());
                    last=pending.take(); deferred=false;
                } else if !deferred {
                    // Locked or mid-recovery: the loop retries every 100 ms, warn once per update.
                    log::warn!("Native clipboard set deferred: portal session not ready");
                    deferred=true;
                }
            }
            if let Some(text)=session.clipboard_poll() {
                if last.as_ref()!=Some(&text) { last=Some(text.clone()); output.send_replace(Some(ClipboardItem::Text(text))); }
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
    });
    ClipboardBridge {incoming,outgoing,ready}
}
