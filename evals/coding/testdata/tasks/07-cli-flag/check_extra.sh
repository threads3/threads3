go build -o "$TMPBIN/greet" ./cmd/greet || exit 1
[ "$("$TMPBIN/greet" -name Bob)" = "Hello, Bob!" ] || { echo "default changed"; exit 1; }
[ "$("$TMPBIN/greet" -name Bob -upper)" = "HELLO, BOB!" ] || { echo "-upper wrong: $("$TMPBIN/greet" -name Bob -upper)"; exit 1; }
[ "$("$TMPBIN/greet" -upper)" = "HELLO, WORLD!" ] || { echo "-upper default name wrong"; exit 1; }
