Removed the `BLOCK_DUMPER_RPC_TIMEOUT` setting; it only bounded the raw RPC read of the finalized head, which no longer exists. A setting left in place is ignored.
