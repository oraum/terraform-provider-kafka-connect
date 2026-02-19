# with basic auth
provider "kafka-connect" {
  alias               = "with-basic-auth"
  url                 = "http://localhost:8087"
  basic_auth_username = "testuser"
  basic_auth_password = "testpassword"
}