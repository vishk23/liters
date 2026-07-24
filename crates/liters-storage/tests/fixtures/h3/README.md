# HTTP/3 loopback test credentials

`cert.pem` / `key.pem` are a **throwaway** self-signed certificate used only by
`tests/http3_loopback.rs`, which stands up an in-process quiche HTTP/3 server on
loopback. The client in that test connects with certificate verification
disabled (`Http3Config { verify_peer: false, .. }`), so the key is never a
secret and never used outside the test. Regenerate with:

```
openssl req -x509 -newkey rsa:2048 -nodes -keyout key.pem -out cert.pem \
  -days 36500 -subj "/CN=liters-h3-test" \
  -addext "subjectAltName=IP:127.0.0.1,DNS:localhost"
```
