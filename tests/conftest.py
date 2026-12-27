"""Global pytest fixtures and environment setup.

ANONYMIZE_SECRET must be set before any import of shared.security, which
now raises RuntimeError if missing. Set a stable test value here so the
entire test suite gets it without each file having to manage it.
"""
import os

# Set before any test module is imported so shared/security.py doesn't crash.
os.environ.setdefault("ANONYMIZE_SECRET", "test-secret-do-not-use-in-prod")