# HTTP streaming (MJPEG)

A camera or other authorized local service may respond with a long-lived
`multipart/x-mixed-replace` response. An ordinary buffered HTTP request cannot
serve this response: reading the entire body delays delivery until EOF.

New HTTP peers negotiate the `http_streaming` capability at registration.
The proxy uses streaming for GET requests to `/stream` or with a multipart MJPEG
Accept header. Older peers return a prompt 501 for such requests so callers can
use their existing authorized snapshot fallback. Ordinary HTTP requests retain
the previous protocol.

- Start (status + headers), ordered chunks of at most 32 KiB, end, ACK and
  cancel messages are scoped to the exact authenticated control session and
  request ID. A chunk is read only after the previous one has been written and
  acknowledged. No old stream messages are replayed during re-connection.
- 16 simultaneous streams per HTTP session and 128 total; finite 15-second idle
  timeout, bounded writes and 30-minute lifetime. Closing the public response
  cancels the local request. Viewers should reconnect or fall back on interruption.
- The configured HTTP registration secret and pinned control TLS remain
  required for private deployments. Public HTTPS must still be terminated by a
  trusted wildcard certificate; local camera endpoints must enforce their own
  existing access token. A label is not an authentication mechanism.

Deploy the server and client together before enabling realtime in a dependent
application. Replacing an executable alone does not configure its registration
secret. Never put registration tokens into a downloadable ZIP or repository.
