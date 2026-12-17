# Connect timeout and resume memory options (#24)

Both connect routes accept the SDK's optional JSON body. An explicit timeout resets the idle
window from the time of the request on a running or resuming sandbox. Like the timeout endpoint,
it requires the update scope in addition to permission to connect. A bodyless connect preserves
the configured window and the existing treatment of an idle running sandbox.

A filesystem sandbox already cold-boots on resume. Asking for a reboot on a paused or resuming
snapshot sandbox returns HTTP 400 before its timeout, activity stamp or desired phase change.
The gateway uses the same template mode and volume-claim policy as the controller when the
sandbox has no explicit mode. Malformed connect fields also leave the sandbox unchanged.

The router tests cover both routes, the two persistence modes, timeout scope, invalid input and
the bodyless path. The Python SDK lifecycle test reconnects with a different timeout and checks
the deadline returned by `get_info()`.

The router regression also checks tenant template lookup for inherited filesystem mode,
volume-claim inference, a missing template and an unavailable template.
