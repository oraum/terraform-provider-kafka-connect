# with client certificate
provider "kafka-connect" {
  url                  = "http://localhost:8083"
  tls_auth_crt         = "/tmp/cert.pem"
  tls_auth_key         = "/tmp/key.pem "
  tls_auth_is_insecure = true # Optional if you do not want to check CA
}