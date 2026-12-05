# Locally supervised endpoint startup

An endpoint profile may own one optional local startup attachment. Profiles without
`startup` retain their existing API-only behavior and digest. The attachment is
covered by the profile digest; its JSON fields are strings and ordered arrays so
Linux can compute the same digest for Windows configuration without accessing the
Windows files.

The Windows fixture profile shape is:

```json
{
  "startup": {
    "id": "operator-openai-loopback",
    "executable": "C:\\Windows\\System32\\WindowsPowerShell\\v1.0\\powershell.exe",
    "executable_sha256": "<lowercase SHA-256 of the pinned PowerShell executable>",
    "arguments": [
      "-NoLogo", "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass",
      "-File", "C:\\ForestWorker\\fixtures\\openai.ps1"
    ],
    "working_directory": "C:\\ForestWorker\\fixtures",
    "environment": {
      "SystemRoot": "C:\\Windows",
      "TEMP": "C:\\ForestWorker\\staging\\runtime-tmp",
      "TMP": "C:\\ForestWorker\\staging\\runtime-tmp"
    }
  }
}
```

Keep the fixture executable hash identical on each worker before signing the
profile. Compute it on each target with:

```powershell
(Get-FileHash -Algorithm SHA256 -LiteralPath 'C:\Windows\System32\WindowsPowerShell\v1.0\powershell.exe').Hash.ToLowerInvariant()
```

Only the local owner profile carries this attachment. Other profiles may point to
the same loopback API without specifying another startup owner. Startup IDs must
be unique among attached profiles. At activation, the worker verifies the actual
executable hash on a bounded blocking thread, clears inherited environment, then
passes only the fixed arguments, working directory, and approved environment to
the existing process-tree containment helper. It does not invoke a shell or
accept a remote executable choice.

The environment accepts only `SystemRoot`, `TEMP`, `TMP`, and `COMPUTERNAME`.
Create the working and temporary directories under the private worker root before
activation. Keep script files named in fixed arguments private and operator
managed; the executable hash does not hash those script contents. Endpoint API
credentials remain separate protected files, never startup arguments or
environment values. Child stdout and stderr are discarded.

The worker waits for the exact model probe after process creation. The process
being alive is not readiness. A child exit triggers bounded exponential restart
backoff, capped at 30 seconds. Endpoint API-only profiles do not start a process.
On WebSocket reconnect the runtime retains its single startup owner and reuses
the same child. Final worker shutdown closes the contained process tree.
Readiness has a 45-second polling budget, plus an in-progress bounded probe or
restart delay. A failed probe leaves the owned service available for a later
activation; the endpoint is not advertised as ready. Windows containment uses
the existing kill-on-job-close Job Object, including abrupt worker termination.
Unix cleanup uses the existing process group on orderly shutdown or Rust drop;
it does not provide cleanup after SIGKILL of the worker itself.

To inspect the signed digest on the worker without activating the endpoint, use:

```powershell
9r.exe worker profile-digest --config C:\ForestWorker\config\worker.json --profile fixture-text@v1
```

Windows service startup uses `start-worker.ps1`, which streams worker output and
records only a redacted marker. `logs\startup.log` is rotated while the worker is
running at 16 MiB, retaining one 16 MiB archive; the existing 60-second restart
delay remains. Both files are created inside the private worker root.
An older oversized active log is reduced to its final 16 MiB when it first
rotates. Native stderr remains in the redacted pipeline under Windows PowerShell
5.1; it does not become a terminating PowerShell error. File-write failures still
terminate the wrapper so Task Scheduler can apply its restart policy.

## Roll out and verify on Windows

1. Deploy both generated `start-worker.cmd` and `start-worker.ps1` with the new
   binary. `worker init` creates both for new roots and refuses to overwrite
   existing enrollment; upgrading the binary alone does not replace old scripts.
2. Preserve the existing credential-backed startup task under the exact standard
   worker account used for DPAPI enrollment. The wrapper does not change task
   identity, logon mode, or scheduler registration. Use the separate elevated
   operator session for Task Scheduler inspection when standard-account CIM
   access is unavailable.
3. Stop the old operator-managed fixture task before attaching startup to its
   owner profile. Other profiles may consume that service without attachments.
   Recompute `profile-digest`, approve and sign that digest, then update the
   local manifest digest. Linux can inspect Windows startup strings without the
   Windows executable; activation verifies the real target file hash.
4. Activate the owner profile and verify exactly one contained service child.
   Repeated activation and control-channel reconnect must retain that child.
   Kill the service child and verify one replacement after bounded backoff, with
   readiness restored only after the exact `/models` probe succeeds.
5. Make the probe unavailable and verify endpoint readiness clears even while
   the child remains alive. Stop the worker and verify its descendants exit.
   Repeat with abrupt worker termination and after reboot to exercise the
   Windows Job Object and the existing standard-account startup task.
6. Emit sustained stdout and stderr while the worker remains running. Verify
   `startup.log` and `startup.log.1` each remain at most 16 MiB, contain redacted
   markers, and the actual child exit code is followed by the 60-second retry.
   Also start with an oversized legacy `startup.log` and verify archive bounds.

Linux tests exercise real child reuse, child crash/replacement, descendant
cleanup, executable mismatch, and unavailable-probe behavior. The Windows
wrapper test checks generated source; the target checks above require actual
Windows execution and are separate acceptance evidence.
