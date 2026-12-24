import hashlib
import hmac
import os
from typing import Optional

_BASE32 = "0123456789bcdefghjkmnpqrstuvwxyz"


def get_hmac_key() -> bytes:
    secret = os.getenv("GDPR_HMAC_SECRET", "")
    if not secret or secret == "replace_with_strong_random_secret_min_32_chars":
        raise ValueError("GDPR_HMAC_SECRET must be set in the environment before pseudonymizing PII.")
    return secret.encode("utf-8")


def hmac_pseudonymize(value: Optional[str], field_name: str) -> Optional[str]:
    if value is None or str(value).strip() == "":
        return None
    key = get_hmac_key()
    msg = f"{field_name}:{str(value).strip().lower()}".encode("utf-8")
    digest = hmac.new(key, msg, hashlib.sha256).hexdigest()
    return f"ps_{field_name[:3]}_{digest[:16]}"


def encode_geohash(lat: Optional[float], lon: Optional[float], precision: int = 5) -> Optional[str]:
    if lat is None or lon is None:
        return None
    if not (-90.0 <= lat <= 90.0 and -180.0 <= lon <= 180.0):
        return None
    lat_interval = [-90.0, 90.0]
    lon_interval = [-180.0, 180.0]
    geohash = []
    bits = [16, 8, 4, 2, 1]
    bit = 0
    ch = 0
    even = True
    while len(geohash) < precision:
        if even:
            mid = (lon_interval[0] + lon_interval[1]) / 2
            if lon >= mid:
                ch |= bits[bit]
                lon_interval[0] = mid
            else:
                lon_interval[1] = mid
        else:
            mid = (lat_interval[0] + lat_interval[1]) / 2
            if lat >= mid:
                ch |= bits[bit]
                lat_interval[0] = mid
            else:
                lat_interval[1] = mid
        even = not even
        if bit < 4:
            bit += 1
        else:
            geohash.append(_BASE32[ch])
            bit = 0
            ch = 0
    return "".join(geohash)