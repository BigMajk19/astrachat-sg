# astrachat-sg

The Signal helper of AstraChat on Android: a small program that connects to Signal as a linked device (like Signal
Desktop) and talks to AstraChat over its standard input and output with the subset of signal-cli's JSON-RPC that
AstraChat's Signal connector uses. The protocol is described at the top of `main.go`. On Windows AstraChat uses
signal-cli instead; the connector is the same.

- Licence: AGPL-3.0 (`LICENSE`), because it is built with signalmeow from mautrix-signal (AGPL-3.0) and libsignal
  (AGPL-3.0). AstraChat is a separate, closed program that only starts this one (ADR 0006 in the AstraChat repository).
- The account's keys and the Signal store are kept in SQLite in AstraChat's private app folder on the phone.
- Signing out removes this linked device from the account (the phone's "Linked devices" list) and deletes its data.
- Files (photos, films, voice messages, documents) are sent and received up to 100 MB, in parts over the pipe; they are
  decrypted in memory and never written to disk by the helper.
- The helper writes only content-free warnings to stderr and nothing to log files: message content never leaves the
  pipe.

## Build

Android only (cgo with the NDK; libsignal is Rust). In the AstraChat repository:

```powershell
tools/Build-LibsignalAndroid.ps1 -Target aarch64-linux-android   # libsignal_ffi.a, from mautrix-signal's libsignal
tools/Build-LibsignalAndroid.ps1 -Target x86_64-linux-android
tools/Build-SignalHelper.ps1                                     # bin/android/<abi>/libastrachat_sg.so
```

Pinned: mautrix-signal `7b63aef63639237d8ae66df4a02a0b914f9cf3e7` (its `pkg/libsignalgo/libsignal` submodule gives the
libsignal version), Go 1.27.5, Rust 1.98.1, NDK 30.0.16248370, API level 26. Android runs programs only from the
installed native libraries, so the helper travels in the APK as `libastrachat_sg.so`.
