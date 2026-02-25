# with basic auth
provider "kafka-connect" {
  url = "http://localhost:8087"

  basic_auth_username = "testuser"
  basic_auth_password = "testpassword"
}
