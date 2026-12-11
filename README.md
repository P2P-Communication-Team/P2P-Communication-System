# P2P UDP Group Communication & Distributed File Sharing System
Serverless multi-party peer-to-peer chat and distributed file-sharing application built over UDP with custom reliability, ordered group messaging, and multi-source chunk failover.

## Build and verify

This project uses C++17, C11, POSIX UDP sockets, and its in-tree SHA-256/HMAC implementation. No OpenSSL or other crypto/network libraries are required.

```sh
make clean
make

make test
```

The node executable is `build/p2p_node`. Start the first node with `./build/p2p_node --port 9000`; join it from another node with `./build/p2p_node --port 9001 --bootstrap 127.0.0.1:9000`. Add `--key 'shared passphrase'` (or set `P2P_CHAT_KEY`) on every node to enable encrypted chat. Set `P2P_FILE_KEY` or use `/filekey <passphrase|off>` to enable encrypted file transfers.

Interactive commands include `/chat`, `/msg`, `/peers`, `/selftest`, `/share`, `/files`, `/download`, `/filekey`, `/filestats`, and `/quit`. Shared files must be at least 2 MiB. Files are split into 64 KiB chunks and transferred as reliable slices.
