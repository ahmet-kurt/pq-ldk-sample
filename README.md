# pq-ldk-sample, `mainnet` branch

This branch is the `main` branch of the node plus one commit. The [README of the `main` branch](https://github.com/ahmet-kurt/pq-ldk-sample/blob/main/README.md) describes the node, its commands and our paper, so this file only describes the extra commit. This commit updates the node to the [`mainnet` branch of pq-rust-lightning](https://github.com/ahmet-kurt/pq-rust-lightning/tree/mainnet) and prepares it for Bitcoin mainnet.

## What the Commit Changes

- **Current rust-lightning.** The node now builds against the `mainnet` branch of pq-rust-lightning, which is based on rust-lightning 879f2bf (December 2026), so the code of the node was adapted to the API changes of that version. The crates of rust-lightning still resolve to `../pq-rust-lightning`, so that checkout must be on its `mainnet` branch as well.
- **Mainnet.** ldk-sample refuses to run on mainnet. However, this node accepts `mainnet` as the network argument and prints a warning at startup, since it is a research node.
- **Pruned bitcoind.** A pruned bitcoind no longer stores the funding blocks of most channels, so the node cannot verify their announcements against the chain. The node therefore accepts channel announcements unverified when bitcoind is pruned. A pruned bitcoind also cannot keep a transaction index, so the node reads the parent transactions of its wallet coins with `gettransaction` instead of `getrawtransaction`.

## Running on Mainnet

The commands and arguments of the `main` branch apply unchanged, with `mainnet` as the network argument. Our two nodes run against one pruned Bitcoin Core v32.1 with `prune=10000`, which keeps about a month of blocks, so a node can catch up after being offline for that long. The two nodes also share one bitcoind wallet.

## Caveats

- This branch is research code built on a development commit of rust-lightning, so a node should only hold small amounts.
- On Windows, the node listens on IPv6 only, so a local peer must connect to `[::1]` instead of `127.0.0.1`.
