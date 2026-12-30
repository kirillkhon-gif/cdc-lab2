# Notes

Team: Kirill Khon

**How to run my image:** `IMAGE=ghcr.io/kirillkhon-gif/cdc-lab2:<full commit SHA> docker compose up`

**One design decision and why:** Each peer has its own send queue and thread. With one shared queue, an unreachable node would block messages to the other node.

**One bug I had, how I found it, and a link to the commit that fixed it:** `seen` counted the message being sent, so receivers waited for it forever. It was found during a code review with an AI assistant and confirmed by the tests. Fix: https://github.com/kirillkhon-gif/cdc-lab2/commit/0ebfdc4
