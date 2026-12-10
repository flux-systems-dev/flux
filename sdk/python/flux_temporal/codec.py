"""Optional client-side zero-knowledge AES-256-GCM `PayloadCodec` for `flux_temporal`."""

from __future__ import annotations

import hashlib
import os
from typing import Iterable, List

import temporalio.api.common.v1 as common_v1
from temporalio.converter import PayloadCodec


class AesGcmPayloadCodec(PayloadCodec):
    """
    Client-side AES-256-GCM payload encryption compatible with Flux Console Browser Unlock.

    `cryptography` is loaded lazily on instantiation so `pip install flux-temporal` works
    with zero native C/Rust crypto dependencies unless `flux-temporal[e2ee]` is used.
    """

    ENCODING = b"binary/encrypted"
    CIPHER = b"AES-256-GCM-HKDF-SHA256"

    def __init__(self, key: bytes | str, *, key_id: str = "default") -> None:
        try:
            from cryptography.hazmat.primitives.ciphers.aead import AESGCM
        except ImportError as exc:
            raise ImportError(
                'Client-side E2EE requires the optional `cryptography` package; '
                'install with: pip install "flux-temporal[e2ee]"'
            ) from exc

        if AESGCM is None:
            raise ImportError(
                'Client-side E2EE requires the optional `cryptography` package; '
                'install with: pip install "flux-temporal[e2ee]"'
            )

        raw_key = (
            hashlib.sha256(key.encode("utf-8")).digest()
            if isinstance(key, str)
            else bytes(key)
        )
        if len(raw_key) != 32:
            raise ValueError("AES-256-GCM key must be 32 bytes (or pass a passphrase string)")
        self._aesgcm = AESGCM(raw_key)
        self._key_id = key_id.encode("utf-8")

    async def encode(self, payloads: Iterable[common_v1.Payload]) -> List[common_v1.Payload]:
        out: List[common_v1.Payload] = []
        for p in payloads:
            nonce = os.urandom(12)
            ciphertext = self._aesgcm.encrypt(nonce, p.SerializeToString(), None)
            out.append(
                common_v1.Payload(
                    metadata={
                        "encoding": self.ENCODING,
                        "encryption-cipher": self.CIPHER,
                        "encryption-key-id": self._key_id,
                    },
                    data=nonce + ciphertext,
                )
            )
        return out

    async def decode(self, payloads: Iterable[common_v1.Payload]) -> List[common_v1.Payload]:
        out: List[common_v1.Payload] = []
        for p in payloads:
            if p.metadata.get("encoding") != self.ENCODING:
                out.append(p)
                continue
            raw = bytes(p.data)
            if len(raw) < 28:
                raise ValueError("Encrypted payload is truncated (missing 12-byte nonce or GCM tag)")
            nonce, ciphertext = raw[:12], raw[12:]
            plaintext = self._aesgcm.decrypt(nonce, ciphertext, None)
            decoded = common_v1.Payload()
            decoded.ParseFromString(plaintext)
            out.append(decoded)
        return out


async def start_codec_http_server(
    codec: PayloadCodec,
    *,
    host: str = "127.0.0.1",
    port: int = 8888,
    allowed_origin: str = "*",
) -> asyncio.AbstractServer:
    """
    Start a lightweight local HTTP `/encode` + `/decode` server compatible with
    Flux Web Console's Local PayloadCodec Browser Unlock (`http://127.0.0.1:8888`).
    """
    import asyncio
    import base64
    import json

    def _wire_to_proto(item: dict) -> common_v1.Payload:
        meta = {
            str(k): base64.b64decode(v) if isinstance(v, str) else bytes(v)
            for k, v in (item.get("metadata") or {}).items()
        }
        raw_data = item.get("data") or ""
        data = base64.b64decode(raw_data) if isinstance(raw_data, str) else bytes(raw_data)
        return common_v1.Payload(metadata=meta, data=data)

    def _proto_to_wire(p: common_v1.Payload) -> dict:
        return {
            "metadata": {
                k: base64.b64encode(bytes(v)).decode("ascii") for k, v in p.metadata.items()
            },
            "data": base64.b64encode(bytes(p.data)).decode("ascii"),
        }

    async def _handle_conn(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=10.0)
            lines = head.decode("latin-1").split("\r\n")
            parts = lines[0].split(" ")
            method = parts[0].upper() if parts else "GET"
            path = parts[1].split("?", 1)[0] if len(parts) > 1 else "/"
            content_len = 0
            for ln in lines[1:]:
                if ln.lower().startswith("content-length:"):
                    content_len = int(ln.split(":", 1)[1].strip())
            body = await asyncio.wait_for(reader.readexactly(content_len), timeout=10.0) if content_len > 0 else b""

            cors_headers = (
                f"Access-Control-Allow-Origin: {allowed_origin}\r\n"
                "Access-Control-Allow-Methods: POST, OPTIONS\r\n"
                "Access-Control-Allow-Headers: Content-Type, Authorization, X-Namespace\r\n"
            )
            if method == "OPTIONS":
                writer.write(f"HTTP/1.1 204 No Content\r\n{cors_headers}Content-Length: 0\r\n\r\n".encode("ascii"))
                await writer.drain()
                return
            if method == "POST" and path in ("/encode", "/decode"):
                req_obj = json.loads(body.decode("utf-8") or "{}")
                in_protos = [_wire_to_proto(item) for item in req_obj.get("payloads", [])]
                out_protos = (
                    await codec.encode(in_protos)
                    if path == "/encode"
                    else await codec.decode(in_protos)
                )
                resp_bytes = json.dumps({"payloads": [_proto_to_wire(p) for p in out_protos]}).encode("utf-8")
                writer.write(
                    (
                        f"HTTP/1.1 200 OK\r\n{cors_headers}"
                        "Content-Type: application/json\r\n"
                        f"Content-Length: {len(resp_bytes)}\r\n\r\n"
                    ).encode("ascii")
                    + resp_bytes
                )
            else:
                msg = b'{"error":"not found"}'
                writer.write(
                    (
                        f"HTTP/1.1 404 Not Found\r\n{cors_headers}"
                        "Content-Type: application/json\r\n"
                        f"Content-Length: {len(msg)}\r\n\r\n"
                    ).encode("ascii")
                    + msg
                )
            await writer.drain()
        except Exception:
            pass
        finally:
            writer.close()

    return await asyncio.start_server(_handle_conn, host, port)
