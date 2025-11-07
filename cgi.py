# Minimal cgi shim for Python 3.13 compatibility
# Provides parse_header and escape used by legacy libraries.
from typing import Tuple, Dict
import html


def parse_header(line: str) -> Tuple[str, Dict[str, str]]:
	"""Very small subset of cgi.parse_header behavior.
	Parses a header like 'text/html; charset="utf-8"' into ("text/html", {"charset": "utf-8"}).
	"""
	if not line:
		return "", {}
	parts = [p.strip() for p in line.split(";")]
	value = parts[0] if parts else ""
	params: Dict[str, str] = {}
	for p in parts[1:]:
		if "=" in p:
			k, v = p.split("=", 1)
			params[k.strip()] = v.strip().strip('"')
	return value, params


def escape(s: str, quote: bool = True) -> str:
	"""Compat wrapper for cgi.escape using html.escape."""
	return html.escape(s, quote=quote)

