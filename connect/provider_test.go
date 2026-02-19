package connect

import (
	"os"
	"testing"

	"github.com/hashicorp/terraform-plugin-framework/providerserver"
	"github.com/hashicorp/terraform-plugin-go/tfprotov6"
)

var (
	// testAccProtoV6ProviderFactories are used to instantiate a provider during
	// acceptance testing. The factory function will be invoked for every Terraform
	// CLI command executed to create a provider server to which the CLI can
	// reattach.
	testAccProtoV6ProviderFactories = map[string]func() (tfprotov6.ProviderServer, error){
		"kafka-connect": providerserver.NewProtocol6WithError(New()()),
	}
)

func testAccPreCheck(t *testing.T) {
	connectVar := "KAFKA_CONNECT_URL"
	value := os.Getenv(connectVar)
	if value == "" {
		t.Fatalf("%s env var must be set", connectVar)
	}
}
