package connect

import (
	"context"
	"crypto/tls"
	"log"
	"os"
	"strconv"

	"github.com/hashicorp/terraform-plugin-framework/datasource"
	"github.com/hashicorp/terraform-plugin-framework/path"
	"github.com/hashicorp/terraform-plugin-framework/provider"
	"github.com/hashicorp/terraform-plugin-framework/provider/schema"
	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/types"
	"github.com/hashicorp/terraform-plugin-log/tflog"
	"gopkg.in/resty.v1"

	kc "github.com/ricardo-ch/go-kafka-connect/v3/lib/connectors"
)

// Ensure the implementation satisfies the expected interfaces.
var (
	_ provider.Provider = &connectProvider{}
)

type connectProviderModel struct {
	Url           types.String `tfsdk:"url"`
	Username      types.String `tfsdk:"basic_auth_username"`
	Password      types.String `tfsdk:"basic_auth_password"`
	TlsRootCaFile types.String `tfsdk:"tls_root_ca_file"`
	TlsCert       types.String `tfsdk:"tls_auth_crt"`
	TlsKey        types.String `tfsdk:"tls_auth_key"`
	IsInsecure    types.Bool   `tfsdk:"tls_auth_is_insecure"`
	Headers       types.Map    `tfsdk:"headers"`
}
type connectProvider struct{}

func (c *connectProvider) Metadata(_ context.Context, _ provider.MetadataRequest, response *provider.MetadataResponse) {
	response.TypeName = "Kafka Connect Provider"
}

func (c *connectProvider) Schema(ctx context.Context, request provider.SchemaRequest, response *provider.SchemaResponse) {
	response.Schema = schema.Schema{
		Attributes: map[string]schema.Attribute{
			"url": schema.StringAttribute{
				Optional:    true,
				Description: "Kafka Connect API URL. This can also be sourced from the `KAFKA_CONNECT_URL` Environment Variable.",
			},
			"basic_auth_username": schema.StringAttribute{
				Optional: true,
			},
			"basic_auth_password": schema.StringAttribute{
				Optional: true,
			},
			"tls_root_ca_file": schema.StringAttribute{
				Optional: true,
			},
			"tls_auth_crt": schema.StringAttribute{
				Optional: true,
			},
			"tls_auth_key": schema.StringAttribute{
				Optional: true,
			},
			"tls_auth_is_insecure": schema.BoolAttribute{
				Optional: true,
			},
			"headers": schema.MapAttribute{
				ElementType: types.StringType,
				Optional:    true,
				// No DefaultFunc here to read from the env on account of this issue:
				// https://github.com/hashicorp/terraform-plugin-sdk/issues/142
			},
		},
	}
}

func (cp *connectProvider) Configure(ctx context.Context, req provider.ConfigureRequest, resp *provider.ConfigureResponse) {
	tflog.Info(ctx, "Initializing KafkaConnect client")

	// Retrieve provider data from configuration
	var config connectProviderModel
	diags := req.Config.Get(ctx, &config)
	resp.Diagnostics.Append(diags...)
	if resp.Diagnostics.HasError() {
		return
	}

	// Default values to environment variables, but override
	// with Terraform configuration value if set.

	addr := os.Getenv("KAFKA_CONNECT_URL")
	user := os.Getenv("KAFKA_CONNECT_BASIC_AUTH_USERNAME")
	pass := os.Getenv("KAFKA_CONNECT_BASIC_AUTH_PASSWORD")
	tlsRootCaFile := os.Getenv("KAFKA_CONNECT_TLS_ROOT_CA_FILE")
	crt := os.Getenv("KAFKA_CONNECT_TLS_AUTH_CRT")
	key := os.Getenv("KAFKA_CONNECT_TLS_AUTH_KEY")
	isInsecure, err := strconv.ParseBool(os.Getenv("KAFKA_CONNECT_TLS_IS_INSECURE"))
	if err != nil {
		resp.Diagnostics.AddError(
			"Unable to Create HashiCups API Client",
			"An unexpected error occurred when creating the HashiCups API client. "+
				"If the error is not clear, please contact the provider developers.\n\n"+
				"HashiCups Client Error: "+err.Error(),
		)
		return
	}

	if !config.Url.IsNull() {
		addr = config.Url.ValueString()
	}

	if !config.Username.IsNull() {
		user = config.Username.ValueString()
	}

	if !config.Password.IsNull() {
		pass = config.Password.ValueString()
	}

	if !config.TlsRootCaFile.IsNull() {
		tlsRootCaFile = config.TlsRootCaFile.ValueString()
	}

	if !config.TlsCert.IsNull() {
		crt = config.TlsCert.ValueString()
	}

	if !config.TlsKey.IsNull() {
		key = config.TlsKey.ValueString()
	}

	if !config.IsInsecure.IsNull() {
		isInsecure = config.IsInsecure.ValueBool()
	}

	if addr == "" {
		resp.Diagnostics.AddAttributeError(
			path.Root("url"),
			"Missing HashiCups API Host",
			"The provider cannot create the HashiCups API client as there is a missing or empty value for the HashiCups API host. "+
				"Set the host value in the configuration or use the HASHICUPS_HOST environment variable. "+
				"If either is already set, ensure the value is not empty.",
		)
	}

	if resp.Diagnostics.HasError() {
		return
	}

	ctx = tflog.SetField(ctx, "hashicups_host", addr)
	ctx = tflog.SetField(ctx, "hashicups_username", user)
	ctx = tflog.SetField(ctx, "hashicups_password", pass)
	ctx = tflog.MaskFieldValuesWithFieldKeys(ctx, "hashicups_password")

	tflog.Debug(ctx, "Creating HashiCups client")

	c := kc.NewClient(addr)
	if user != "" && pass != "" {
		c.SetBasicAuth(user, pass)
	}

	if tlsRootCaFile != "" {
		resty.SetRootCertificate(tlsRootCaFile)
	}

	log.Printf("[INFO]Cert : %s\nKey: %s", crt, key)
	log.Printf("[INFO]SSl connection is insecure : %t", isInsecure)

	if crt != "" && key != "" {
		cert, err := tls.LoadX509KeyPair(crt, key)
		if err != nil {
			log.Fatalf("client: loadkeys: %s", err)
		} else {
			if isInsecure {
				c.SetInsecureSSL()
			}
			c.SetClientCertificates(cert)
		}
	}

	headers := config.Headers.Elements()
	if headers != nil {
		for k, v := range headers {
			c.SetHeader(k, v.String())
		}
	}

	resp.ResourceData = c
}

func (c *connectProvider) DataSources(ctx context.Context) []func() datasource.DataSource {
	return []func() datasource.DataSource{}
}

func (c *connectProvider) Resources(ctx context.Context) []func() resource.Resource {
	return []func() resource.Resource{}

}

func New() func() provider.Provider {
	return func() provider.Provider {
		return &connectProvider{}
	}
}
