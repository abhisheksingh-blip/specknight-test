import logging
import unittest

from amazon_sales.extract.sp_api_client import (
    MAX_ATTEMPTS,
    CredentialError,
    SourceUnavailableError,
    SpApiClient,
    SpApiError,
)

from .helpers import FakeResponse, FakeSession

SECRETS = {
    "acct-refresh_token": "Atzr|refresh-secret-value",
    "acct-lwa_client_id": "amzn1.application-oa2-client.test",
    "acct-lwa_client_secret": "client-secret-value",
}


def make_client(session, sleeps=None):
    sleeps = sleeps if sleeps is not None else []
    return SpApiClient(
        "acct",
        "https://sellingpartnerapi-na.amazon.com",
        secrets_getter=lambda scope, key: SECRETS[key],
        session=session,
        sleep=sleeps.append,
        rand=lambda: 0.5,
    )


class SpApiClientTests(unittest.TestCase):
    def test_backoff_on_429_then_success(self):
        session = FakeSession(responses=[
            FakeResponse(429, {}, {"x-amzn-RateLimit-Limit": "0.0167"}),
            FakeResponse(429, {}, {"x-amzn-RateLimit-Limit": "0.0167"}),
            FakeResponse(200, {"payload": {"ok": True}}),
        ])
        sleeps = []
        body = make_client(session, sleeps).request("GET", "/orders/v0/orders")
        self.assertEqual(body, {"payload": {"ok": True}})
        self.assertEqual(len(sleeps), 2)
        # 1 / 0.0167 requests per second ~ 60 s minimum wait from the rate-limit header
        self.assertTrue(all(s >= 59 for s in sleeps))

    def test_persistent_503_raises_source_unavailable(self):
        session = FakeSession(responses=[FakeResponse(503, {}) for _ in range(MAX_ATTEMPTS)])
        sleeps = []
        with self.assertRaises(SourceUnavailableError):
            make_client(session, sleeps).request("GET", "/orders/v0/orders")
        self.assertEqual(len(sleeps), MAX_ATTEMPTS)

    def test_invalid_grant_raises_credential_error_without_retry(self):
        session = FakeSession(token_responses=[FakeResponse(400, {"error": "invalid_grant"})])
        with self.assertRaisesRegex(CredentialError, "account acct rejected – re-authorize"):
            make_client(session).request("GET", "/orders/v0/orders")
        self.assertEqual([c[0] for c in session.calls], ["POST"])

    def test_expired_token_refreshes_once_then_credential_error(self):
        session = FakeSession(responses=[FakeResponse(403, {}), FakeResponse(200, {"ok": 1})])
        self.assertEqual(make_client(session).request("GET", "/x"), {"ok": 1})
        session = FakeSession(responses=[FakeResponse(403, {}), FakeResponse(403, {})])
        with self.assertRaises(CredentialError):
            make_client(session).request("GET", "/x")

    def test_client_error_is_not_retried(self):
        session = FakeSession(responses=[FakeResponse(400, {"errors": [{"code": "InvalidInput", "message": "bad"}]})])
        with self.assertRaisesRegex(SpApiError, "InvalidInput"):
            make_client(session).request("GET", "/x")

    def test_access_token_cached(self):
        session = FakeSession(responses=[FakeResponse(200, {}), FakeResponse(200, {})])
        client = make_client(session)
        client.request("GET", "/a")
        client.request("GET", "/b")
        self.assertEqual(sum(1 for c in session.calls if c[0] == "POST"), 1)
        self.assertEqual(session.calls[1][3]["x-amz-access-token"], "Atza|tok-123456")

    def test_secrets_never_logged(self):
        session = FakeSession(responses=[FakeResponse(429, {}), FakeResponse(200, {})])
        client = make_client(session)
        with self.assertLogs("amazon_sales.extract.sp_api_client", level="DEBUG") as logs:
            client.request("GET", "/orders/v0/orders")
            logging.getLogger("amazon_sales.extract.sp_api_client").debug(
                "debug dump refresh_token=%s x-amz-access-token: %s secret %s",
                SECRETS["acct-refresh_token"], "Atza|tok-123456", SECRETS["acct-lwa_client_secret"],
            )
        text = "\n".join(logs.output)
        for secret in [*SECRETS.values(), "Atza|tok-123456"]:
            if secret != SECRETS["acct-lwa_client_id"]:
                self.assertNotIn(secret, text)
        self.assertIn("***", text)


if __name__ == "__main__":
    unittest.main()
