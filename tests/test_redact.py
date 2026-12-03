from mongo_survey.connection import redact_uri


def test_redacts_password():
    assert redact_uri("mongodb+srv://u:s3cr3t@c.example.net/?x=1") == "mongodb+srv://u:***@c.example.net/?x=1"


def test_encoded_at_sign_in_userinfo():
    assert redact_uri("mongodb://u:p%40ss@h1,h2/") == "mongodb://u:***@h1,h2/"


def test_no_credentials_unchanged():
    assert redact_uri("mongodb://localhost:27017") == "mongodb://localhost:27017"


def test_user_only():
    assert redact_uri("mongodb://u@h/?authMechanism=MONGODB-X509") == "mongodb://u@h/?authMechanism=MONGODB-X509"


def test_uri_file_selection(tmp_path):
    import pytest
    from mongo_survey.connection import list_uris, read_uri

    f = tmp_path / "notes.txt"
    f.write_text("prod (read only): mongodb+srv://ro:pw1@prod.ab1cd.mongodb.net/?appName=x\n"
                 "staging: 'mongodb://st:pw2@h1:27017,h2:27017/?replicaSet=rs0'.\n"
                 "same again: mongodb+srv://ro:pw1@prod.ab1cd.mongodb.net/?appName=x\n")
    with pytest.raises(SystemExit, match="holds 2 connection strings"):
        read_uri(None, str(f))
    assert read_uri(None, str(f), "prod.ab1cd.mongodb.net") == "mongodb+srv://ro:pw1@prod.ab1cd.mongodb.net/?appName=x"
    assert read_uri(None, str(f), "h2:27017") == "mongodb://st:pw2@h1:27017,h2:27017/?replicaSet=rs0"
    with pytest.raises(SystemExit, match="no connection string has host") as e:
        read_uri(None, str(f), "prod")             # exact host match only
    assert "pw1" not in str(e.value) and "ro:***@" in str(e.value)
    listing = list_uris(str(f))
    assert "pw1" not in listing and "pw2" not in listing and listing.count("***") == 2
    f.write_text("  mongodb://a  \n")
    assert read_uri(None, str(f)) == "mongodb://a"
    f.write_text("nothing here")
    with pytest.raises(SystemExit, match="no mongodb"):
        read_uri(None, str(f))


def test_resolve_srv_builds_seed_list(monkeypatch):
    import dns.resolver
    from mongo_survey.connection import resolve_srv

    class A:
        def __init__(self, target, port):
            self.target, self.port = target, port

    class T:
        strings = [b"authSource=admin&replicaSet=atlas-x-shard-0"]

    def fake_resolve(self, name, rtype):
        if rtype == "SRV":
            return [A("c-00.ab1cd.mongodb.net.", 27017), A("c-01.ab1cd.mongodb.net.", 27017)]
        return [T()]

    monkeypatch.setattr(dns.resolver.Resolver, "resolve", fake_resolve)
    out = resolve_srv("mongodb+srv://u:p%40w@c.ab1cd.mongodb.net/db?appName=a", "1.1.1.1")
    assert out == ("mongodb://u:p%40w@c-00.ab1cd.mongodb.net:27017,c-01.ab1cd.mongodb.net:27017/db"
                   "?authSource=admin&replicaSet=atlas-x-shard-0&appName=a&tls=true")


def test_resolve_srv_rejects_foreign_target(monkeypatch):
    import dns.resolver
    import pytest
    from mongo_survey.connection import resolve_srv

    class A:
        target, port = "evil.example.com.", 27017

    monkeypatch.setattr(dns.resolver.Resolver, "resolve", lambda self, n, t: [A()])
    with pytest.raises(SystemExit, match="outside"):
        resolve_srv("mongodb+srv://c.ab1cd.mongodb.net/", "1.1.1.1")
