package journal

// Real single-block frames produced by the zstd CLI (zstd -3 --no-check, which
// is the frame shape journald writes: content size declared, no checksum, the
// whole field in ONE compressed block with Huffman literals). The decoded
// payload is realBody behind a field name.

import (
	hexenc "encoding/hex"
)

var (
	realMessageFrame, _  = hexenc.DecodeString("28b52ffd604402fd0900424d261d7049da06089ed64e4b32a462d1e716fb1b0e68a6d6d520531b005515ceadf44976f2e6c5df94b4398f49a044980d43a018f86562df47f1d7d671ac6946a3e78b3499cfc63af0ace7cc28024a715696e896528a02a66aa54fb26d6d7f6d156188301b1e3da9e14f1ac41d213d4eb4f34406eda807d099705b47b83c874a86eff43b63abbbb75e4d7680b2cd65a323ad4cc150407038180c024ea8e1ce8c0c4debd71a10124214b437102885aa88281d6eb38f9850f6893df9ac6fb300a3dcd51036d12428f82348087b16452e94f02b680aa22dbe3b60238fee185b3b34477405514bc645a97b9c91093e5228c082dfa20b8cdbfd9a1108c53823d0ea301e63b7db340849596da0efa4db7d8f70af4c33b81ee56587b515d0ac4eadc9741ee6afe3d7b064b9343ffcb44035649c84778019f1536629da22cf72a50a")
	realUnwantedFrame, _ = hexenc.DecodeString("28b52ffd6045020d0a0052cd261e7049d306083cad3d44882189459f2b79e33e0233253900ad81e1f9ff8719adf44bf6f2e6c5df94b4398f49a054988f23c010f86562df47f1d75692ac6946a3e78b3499cfc74af0ace7ec30000ae3ac6cd12d8ac24030552bfd926d6bfb6bab084385d9f0e8490d7fd220ee08e971a29d273268473d43e7c26d5de1f2242a19bed3ef8cadeede7a355902ca36978daeb432084181c16100e170104ea8e1ce8c0c4debd71a10124214b437102885aa88281d6eb38f9850f6893df9ac6fb300a3dcd51036d12428f82348087b16452e94f02b680aa22dbe3b60238fee185b3b34477405514bc645a97b9c91093e5228c082dfa20b8cdbfd9a1108c53823d0ea301e63b7db340849596da0efa4db7d8f70af4c33b81ee56587b515d0ac4eadc9741ee6afe3d7b064b9343ffcb44035649c84778019f1536629da22d072a50a")
	realMessagePayload   = "MESSAGE=" + realBody
	realUnwantedPayload  = "UNWANTED=" + realBody
)

const realBody = "authenticating port error accepted publickey exit-code daniel disconnected accepted failed opened sshd for retry timeout publickey uid=1000 for retry accepted from user accepted error accepted user sshd 10.0.0.12 closed timeout port exit-code from by ssh2 daniel session disconnected daniel publickey accepted opened reload exit-code retry authenticating started started disconnected by uid=1000 ssh2 uid=1000 for by result reload user service closed publickey from failed timeout 51322 user port reload timeout sshd publickey authenticating user invalid reload started publickey for connection stopped publickey accepted by service closed preauth invalid systemd started invalid 51322 from reload accepted opened closed 10.0.0.12 uid=1000 error error reload for 51322 service error connection 10.0.0.12 retry connection timeout"
