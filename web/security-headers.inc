add_header X-Frame-Options "DENY" always;
add_header Referrer-Policy "strict-origin-when-cross-origin" always;
add_header X-Content-Type-Options "nosniff" always;
add_header Content-Security-Policy "default-src 'self'; connect-src 'self' http://localhost:8080 ws://localhost:8080 http://127.0.0.1:9000; img-src 'self' data:; style-src 'self' 'unsafe-inline'; frame-ancestors 'none'" always;
