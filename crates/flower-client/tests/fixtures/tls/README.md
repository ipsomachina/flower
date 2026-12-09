# Client TLS test certificates

The HTTP/2 transport tests and the cluster's TLS failover test call
`localhost()` to create a fresh CA and a short-lived certificate for
`localhost` and `127.0.0.1`. Every call uses a separate temporary directory
and generates its own keys. The untrusted-server test uses two independent CAs.
