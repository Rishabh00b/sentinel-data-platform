"""API key roles for environments that enable authenticated access."""
import os
from secrets import compare_digest
from fastapi import HTTPException, Request

def authorize(request: Request):
    writer = os.getenv("SENTINEL_WRITE_KEY","")
    reader = os.getenv("SENTINEL_READ_KEY","")
    if not writer and not reader:
        return
    if not writer or not reader or writer == reader:
        raise HTTPException(503,"Configure distinct read and write credentials")
    key = request.headers.get("X-API-Key","").encode()
    if compare_digest(key, writer.encode()):
        return
    if compare_digest(key, reader.encode()):
        if request.method == "GET":
            return
        raise HTTPException(403,"Write credential required")
    raise HTTPException(401,"Valid API key required")
