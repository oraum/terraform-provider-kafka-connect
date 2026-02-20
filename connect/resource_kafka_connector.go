package connect

import (
	"context"
	"fmt"
	"log"
	"math/rand"
	"strings"
	"time"

	"github.com/hashicorp/terraform-plugin-framework-timeouts/resource/timeouts"
	"github.com/hashicorp/terraform-plugin-framework/path"
	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/planmodifier"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/stringplanmodifier"
	"github.com/hashicorp/terraform-plugin-framework/types"
	"github.com/hashicorp/terraform-plugin-log/tflog"
	kc "github.com/ricardo-ch/go-kafka-connect/v3/lib/connectors"
)

// Ensure the implementation satisfies the expected interfaces.
var (
	_ resource.Resource                   = &kafkaConnectorResource{}
	_ resource.ResourceWithConfigure      = &kafkaConnectorResource{}
	_ resource.ResourceWithImportState    = &kafkaConnectorResource{}
	_ resource.ResourceWithValidateConfig = &kafkaConnectorResource{}
)

// NewConnectorResource is a helper function to simplify the provider implementation.
func NewConnectorResource() resource.Resource {
	return &kafkaConnectorResource{}
}

// connectorResourceModel maps the resource schema data.
type connectorResourceModel struct {
	ID              types.String   `tfsdk:"id"`
	Name            types.String   `tfsdk:"name"`
	Config          types.Map      `tfsdk:"config"`
	ConfigSensitive types.Map      `tfsdk:"config_sensitive"`
	Timeouts        timeouts.Value `tfsdk:"timeouts"`
}

// kafkaConnectorResource is the resource implementation.
type kafkaConnectorResource struct {
	kc kc.HighLevelClient
}

func (k *kafkaConnectorResource) Metadata(_ context.Context, req resource.MetadataRequest, resp *resource.MetadataResponse) {
	resp.TypeName = req.ProviderTypeName + "_connector"
}

func (k *kafkaConnectorResource) Schema(ctx context.Context, _ resource.SchemaRequest, resp *resource.SchemaResponse) {
	resp.Schema = schema.Schema{
		Attributes: map[string]schema.Attribute{
			"id": schema.StringAttribute{
				Computed: true,
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.UseStateForUnknown(),
				},
			},
			"name": schema.StringAttribute{
				Required: true,
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.RequiresReplace(),
				},
				Description: "The name of the connector",
			},
			"config": schema.MapAttribute{
				ElementType: types.StringType,
				Optional:    true,
				Description: "A map of string k/v attributes.",
			},
			"config_sensitive": schema.MapAttribute{
				ElementType: types.StringType,
				Optional:    true,
				Sensitive:   true,
				Description: "A map of string k/v attributes which are sensitive, such as passwords.",
			},
		},
		Blocks: map[string]schema.Block{
			"timeouts": timeouts.Block(ctx, timeouts.Opts{
				Create: true,
				Update: true,
				Delete: true,
			}),
		},
	}
}

func (k *kafkaConnectorResource) Create(ctx context.Context, req resource.CreateRequest, resp *resource.CreateResponse) {
	var plan connectorResourceModel

	// Read Terraform prior state data into the model
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	if resp.Diagnostics.HasError() {
		return
	}

	name := plan.Name.ValueString()

	config := mergeConfig(ctx, plan.Config, plan.ConfigSensitive)
	//sensitiveKeys := extractKeys(sensitiveConfig)

	createReq := kc.CreateConnectorRequest{
		ConnectorRequest: kc.ConnectorRequest{
			Name: name,
		},
		Config: config,
	}

	connectorResponse, err := k.kc.CreateConnector(createReq, true)
	if err != nil {
		resp.Diagnostics.AddError("Error Creating Connector", "Error creating connector "+err.Error())
		return
	}
	resp.State.Set(ctx, plan)
	resp.State.SetAttribute(ctx, path.Root("id"), plan.Name)

	fmt.Printf("[INFO] Created the connector %v\n", connectorResponse)
	/*
		if err == nil {
			newConfFiltered := removeSecondKeysFromFirst(connectorResponse.Config, sensitiveCache)
			d.SetId(name)
			d.Set("config_sensitive", sensitiveCache)
			d.Set("config", newConfFiltered)
			resp.State.Set(ctx, plan)
		}

		if err != nil {
			return err
		}

		return readWithRetry(d, meta, d.Timeout(schema.TimeoutCreate))*/

}

func extractKeys(config map[string]string) []string {
	keys := make([]string, len(config))
	for key := range config {
		keys = append(keys, key)
	}
	return keys
}

func mergeConfig(ctx context.Context, first types.Map, second types.Map) map[string]interface{} {
	union := make(map[string]interface{})
	for k, v := range first.Elements() {
		switch x := v.(type) {
		case types.String:
			union[k] = x.ValueString()
		}
	}

	for k, v := range second.Elements() {
		union[k] = v.String()
	}
	return union
}

func (k *kafkaConnectorResource) ValidateConfig(ctx context.Context, req resource.ValidateConfigRequest, resp *resource.ValidateConfigResponse) {
	var data connectorResourceModel

	resp.Diagnostics.Append(req.Config.Get(ctx, &data)...)
	if resp.Diagnostics.HasError() {
		return
	}
	if data.Config.IsNull() || data.Config.IsUnknown() {
		return
	}
	name := data.Name
	config := data.Config.Elements()
	if n, ok := config["name"]; ok && !name.Equal(n) {
		resp.Diagnostics.AddAttributeError(path.Root("config").AtMapKey("name"), "Config Error", "config.name must be identical to the resource name")
		return
	} else if !ok {
		resp.Diagnostics.AddAttributeError(path.Root("config"), "Config Error", "config.name is the mandatory field identical to the resource name")
		return
	}

}

func (k *kafkaConnectorResource) Read(ctx context.Context, req resource.ReadRequest, resp *resource.ReadResponse) {
	var data connectorResourceModel

	// Read Terraform prior state data into the model
	resp.Diagnostics.Append(req.State.Get(ctx, &data)...)
	if resp.Diagnostics.HasError() {
		return
	}
	name := data.Name.ValueString()
	ctx = tflog.SetField(ctx, "connector", name)
	readReq := kc.ConnectorRequest{
		Name: name,
	}

	tflog.Info(ctx, "Attempting to read remote data for connector "+name)
	tflog.Info(ctx, "Current local config nonsensitive values are: "+data.Config.String())
	//log.Printf("[INFO] Current local config_sensitive values are: %v", sensitiveCache)
	conn, err := k.kc.GetConnector(readReq)

	if err != nil {
		resp.Diagnostics.AddError("Error reading connector", "Could not read connector "+err.Error())
		return
	}

	// we do not want the sensitive values to appear in the non-masked 'config' field
	// use cached sensitive values to get the correct keys to remove from the newly read config
	sensitiveCache := make(map[string]string, len(data.ConfigSensitive.Elements()))
	resp.Diagnostics.Append(data.ConfigSensitive.ElementsAs(ctx, &sensitiveCache, false)...)
	if resp.Diagnostics.HasError() {
		return
	}
	newConfFiltered := removeSecondKeysFromFirst(conn.Config, sensitiveCache)

	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("config"), newConfFiltered)...)
	tflog.Info(ctx, "Local config nonsensitive data updated to ", newConfFiltered)
	//log.Printf("[INFO] Local config_sensitive data updated to %v", sensitiveCache)
	if data.ID.IsUnknown() || data.ID.IsNull() {
		resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("id"), name)...)
	}

}

func (k *kafkaConnectorResource) Update(ctx context.Context, req resource.UpdateRequest, resp *resource.UpdateResponse) {
	//TODO implement me
	//panic("implement me")
}

func (k *kafkaConnectorResource) Delete(ctx context.Context, req resource.DeleteRequest, resp *resource.DeleteResponse) {
	var data connectorResourceModel

	// Read Terraform prior state data into the model
	resp.Diagnostics.Append(req.State.Get(ctx, &data)...)
	if resp.Diagnostics.HasError() {
		return
	}

	name := data.Name.ValueString()
	delReq := kc.ConnectorRequest{
		Name: name,
	}

	tflog.Info(ctx, fmt.Sprintf("Deleting the connector %s\n", name))
	deleteTimeout, diags := data.Timeouts.Delete(ctx, 60*time.Second)
	resp.Diagnostics.Append(diags...)

	if resp.Diagnostics.HasError() {
		return
	}

	err := withRebalanceRetry(func() error {
		_, derr := k.kc.DeleteConnector(delReq, true)
		return derr
	}, deleteTimeout)
	if err != nil {
		resp.Diagnostics.AddError(
			"Missing HashiCups API Host",
			"The provider cannot create the HashiCups API client as there is a missing or empty value for the HashiCups API host. "+
				"Set the host value in the configuration or use the HASHICUPS_HOST environment variable. "+
				"If either is already set, ensure the value is not empty.",
		)
	}

}

func (k *kafkaConnectorResource) Configure(ctx context.Context, req resource.ConfigureRequest, resp *resource.ConfigureResponse) {
	// Add a nil check when handling ProviderData because Terraform
	// sets that data after it calls the ConfigureProvider RPC.
	if req.ProviderData == nil {
		return
	}

	client, ok := req.ProviderData.(kc.HighLevelClient)

	if !ok {
		resp.Diagnostics.AddError(
			"Unexpected Data Source Configure Type",
			fmt.Sprintf("Expected *hashicups.Client, got: %T. Please report this issue to the provider developers.", req.ProviderData),
		)

		return
	}

	k.kc = client
}

func (k *kafkaConnectorResource) ImportState(ctx context.Context, req resource.ImportStateRequest, resp *resource.ImportStateResponse) {
	tflog.Info(ctx, fmt.Sprintf("Import connector with name: %s", req.ID))
	// Retrieve import ID and save to id attribute
	resource.ImportStatePassthroughID(ctx, path.Root("name"), req, resp)
}

/*
func connectorCreate(d *schema.ResourceData, meta interface{}) error {
	c := meta.(kc.HighLevelClient)
	name := nameFromRD(d)

	config, sensitiveCache := configFromRD(d)
	if n, ok := config["name"]; ok && n != name {
		return errors.New("config.name must be identical to the resource name")
	} else if !ok {
		return errors.New("config.name is the mandatory field identical to the resource name")
	}

	req := kc.CreateConnectorRequest{
		ConnectorRequest: kc.ConnectorRequest{
			Name: name,
		},
		Config: config,
	}

	connectorResponse, err := c.CreateConnector(req, true)

	fmt.Printf("[INFO] Created the connector %v\n", connectorResponse)

	if err == nil {
		newConfFiltered := removeSecondKeysFromFirst(connectorResponse.Config, sensitiveCache)
		d.SetId(name)
		d.Set("config_sensitive", sensitiveCache)
		d.Set("config", newConfFiltered)
	}

	if err != nil {
		return err
	}

	return readWithRetry(d, meta, d.Timeout(schema.TimeoutCreate))
}

func connectorUpdate(d *schema.ResourceData, meta interface{}) error {
	c := meta.(kc.HighLevelClient)

	name := nameFromRD(d)

	config, sensitiveCache := configFromRD(d)
	if n, ok := config["name"]; ok && n != name {
		return errors.New("config.name must be identical to the resource name")
	} else if !ok {
		return errors.New("config.name is the mandatory field identical to the resource name")
	}

	log.Printf("[INFO] Requesting update to connector %v", name)
	req := kc.CreateConnectorRequest{
		ConnectorRequest: kc.ConnectorRequest{
			Name: name,
		},
		Config: config,
	}

	log.Printf("[INFO] Looking for %s", name)
	var conn kc.ConnectorResponse
	var err error
	err = withRebalanceRetry(func() error {
		conn, err = c.UpdateConnector(req, true)
		return err
	}, d.Timeout(schema.TimeoutUpdate))

	if err == nil {
		newConfFiltered := removeSecondKeysFromFirst(conn.Config, sensitiveCache)
		//log.Printf("[INFO] Full config received from update is: %v", conn.Config)
		log.Printf("[INFO] Local config nonsensitive updated to: %v", newConfFiltered)
		//log.Printf("[INFO] Local config_sensitive updated to:  %v", sensitiveCache)
		d.Set("config", newConfFiltered)
		d.Set("config_sensitive", sensitiveCache)
	}

	if err != nil {
		return err
	}

	return readWithRetry(d, meta, d.Timeout(schema.TimeoutUpdate))
}

// readWithRetry wraps the connectorRead function with retry functionality that
// will attempt to read the connector again if a rebalance operation is
// detected.
func readWithRetry(d *schema.ResourceData, meta interface{}, timeout time.Duration) error {
	return withRebalanceRetry(func() error {
		return connectorRead(d, meta)
	}, timeout)
}
*/
// withRebalanceRetry executes the provided function with exponential backoff
// retry logic specifically designed to handle Kafka Connect rebalancing
// scenarios. The timeout parameter specifies how long to wait for rebalancing
// to complete.
func withRebalanceRetry(fn func() error, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	backoff := 250 * time.Millisecond
	const maxBackoff = 5 * time.Second
	for {
		err := fn()
		if err == nil {
			return nil
		}
		if !isRebalanceError(err) {
			return err
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("timed out waiting for Kafka Connect rebalance to finish: %w", err)
		}
		jitter := time.Duration(rand.Int63n(int64(backoff / 2)))
		sleep := backoff + jitter
		log.Printf("[INFO] Connect rebalance in progress; retrying after %.2fs ... (%v)", sleep.Seconds(), err)
		time.Sleep(sleep)
		if backoff < maxBackoff {
			backoff *= 2
			if backoff > maxBackoff {
				backoff = maxBackoff
			}
		}
	}
}

// isRebalanceError tries to detect the Connect 409 window and related exceptions.
func isRebalanceError(err error) bool {
	msg := strings.ToLower(err.Error())
	if strings.Contains(msg, "rebalance") ||
		strings.Contains(msg, "rebalanceexpected") ||
		strings.Contains(msg, "rebalance is expected") ||
		strings.Contains(msg, "conflicting operation") {
		return true
	}

	return strings.Contains(msg, "409")
}

/*
// Returns a full config (inclusive of sensitive values) and a config of just the sensitive values
// The first is intended to be passed to CreateConnectorRequest
// The second is intended to preserve knowledge of which keys are sensitive information in the incoming
// ConnectorResponse.Config

	func configFromRD(d *schema.ResourceData) (map[string]interface{}, map[string]interface{}) {
		cfg := mapFromRD(d, "config")
		scfg := mapFromRD(d, "config_sensitive")
		config := combineMaps(cfg, scfg)
		return config, scfg
	}

// if there are duplicate keys this will always take the kv from second!!!

	func combineMaps(first map[string]interface{}, second map[string]interface{}) map[string]interface{} {
		union := make(map[string]interface{})
		for k, v := range first {
			union[k] = v
		}
		for k, v := range second {
			union[k] = v
		}
		return union
	}
*/
func removeSecondKeysFromFirst(first map[string]interface{}, second map[string]string) map[string]interface{} {
	for k := range second {
		delete(first, k)
	}
	return first
}
