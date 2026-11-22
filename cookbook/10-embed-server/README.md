# 10-embed-server — embedded HTTP API

`server.New` serves the HTTP API in-process on `127.0.0.1:0`; the `client` SDK goes through Submit / Watch / Get.

Run: `go run ./cookbook/10-embed-server` (`-live` uses a real provider).
