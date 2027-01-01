table fla_front_auth {
  "front_key": "test-front-key-not-a-live-secret",
  "cdn_key": "test-cdn-key-not-a-live-secret",
}


table fla_fos_buckets {
  "AAAAAAAAAAAAAAAAAAAAAA": "fos-test-logs|us-east-1",
}


table fla_fos_credentials {
  "AAAAAAAAAAAAAAAAAAAAAA.ak": "fixture-access",
  "AAAAAAAAAAAAAAAAAAAAAA.sk": "fixture-secret",
}


table fla_static_fos {
  "bucket": "fos-test-static",
  "region": "us-east-1",
  "ak": "fixture-static-access",
  "sk": "fixture-static-secret",
  "build_sha": "0123456789abcdef0123456789abcdef01234567",
}

include "../main.vcl";
