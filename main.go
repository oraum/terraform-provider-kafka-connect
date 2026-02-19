package main

import (
	"context"
	"flag"
	"log"

	c "github.com/Mongey/terraform-provider-kafka-connect/connect"
	"github.com/hashicorp/terraform-plugin-framework/providerserver"
)

func main() {
	var debug bool

	flag.BoolVar(&debug, "debug", false, "set to true to run the provider with support for debuggers like delve")
	flag.Parse()

	opts := providerserver.ServeOpts{
		Address: "registry.terraform.io/Mongey/terraform-provider-kafka-connect",
		Debug:   debug,
	}

	err := providerserver.Serve(context.Background(), c.New(), opts)

	if err != nil {
		log.Fatal(err.Error())
	}
}
