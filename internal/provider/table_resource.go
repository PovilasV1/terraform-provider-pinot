// internal/provider/table_resource.go
package provider

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/hashicorp/terraform-plugin-framework-jsontypes/jsontypes"
	"github.com/hashicorp/terraform-plugin-framework-validators/int64validator"
	"github.com/hashicorp/terraform-plugin-framework-validators/stringvalidator"
	"github.com/hashicorp/terraform-plugin-framework/diag"
	"github.com/hashicorp/terraform-plugin-framework/path"
	"github.com/hashicorp/terraform-plugin-framework/resource"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/planmodifier"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/stringplanmodifier"
	"github.com/hashicorp/terraform-plugin-framework/schema/validator"
	"github.com/hashicorp/terraform-plugin-framework/tfsdk"
	"github.com/hashicorp/terraform-plugin-framework/types"
	"terraform-provider-pinot/internal/client"
)

var _ resource.Resource = &TableResource{}
var _ resource.ResourceWithImportState = &TableResource{}
var _ resource.ResourceWithValidateConfig = &TableResource{}

type TableResource struct {
	client *client.PinotClient
}

type TableResourceModel struct {
	ID                     types.String         `tfsdk:"id"`
	TableName              types.String         `tfsdk:"table_name"`
	TableType              types.String         `tfsdk:"table_type"`
	TableConfig            jsontypes.Normalized `tfsdk:"table_config"`
	KafkaUsername          types.String         `tfsdk:"kafka_username"`
	KafkaPassword          types.String         `tfsdk:"kafka_password"`
	KafkaPasswordWO        types.String         `tfsdk:"kafka_password_wo"`
	KafkaPasswordWOVersion types.Int64          `tfsdk:"kafka_password_wo_version"`
	SaslJaasConfig         types.String         `tfsdk:"sasl_jaas_config"`
}

// Treat table config as a passthrough JSON object so we don't drop fields.
type TableConfig = map[string]interface{}

func NewTableResource() resource.Resource {
	return &TableResource{}
}

func (r *TableResource) Metadata(ctx context.Context, req resource.MetadataRequest, resp *resource.MetadataResponse) {
	resp.TypeName = req.ProviderTypeName + "_table"
}

func (r *TableResource) Schema(ctx context.Context, req resource.SchemaRequest, resp *resource.SchemaResponse) {
	resp.Schema = schema.Schema{
		MarkdownDescription: "Manages a Pinot table (OFFLINE or REALTIME)",
		Attributes: map[string]schema.Attribute{
			"id": schema.StringAttribute{
				Computed:            true,
				MarkdownDescription: "Table identifier `<logical>_<TYPE>` (e.g., `user_events_OFFLINE`).",
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.UseStateForUnknown(),
				},
			},
			"table_name": schema.StringAttribute{
				Required:            true,
				MarkdownDescription: "Logical table name without suffix (e.g., `user_events`).",
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.RequiresReplace(),
				},
			},
			"table_type": schema.StringAttribute{
				Required:            true,
				MarkdownDescription: "Type of table: `OFFLINE` or `REALTIME`.",
				Validators: []validator.String{
					stringvalidator.OneOf("OFFLINE", "REALTIME"),
				},
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.RequiresReplace(),
				},
			},
			"table_config": schema.StringAttribute{
				Required:            true,
				MarkdownDescription: "JSON configuration of the Pinot table. Prefer `jsonencode({...})` for stability.",
				CustomType:          jsontypes.NormalizedType{},
				PlanModifiers: []planmodifier.String{
					JSONNullsIgnoredPlanModifier(),
				},
			},
			"kafka_username": schema.StringAttribute{
				Optional:            true,
				MarkdownDescription: "Optional Kafka username to inject into ingestionConfig.streamIngestionConfig.streamConfigMaps.sasl.jaas.config.",
			},
			"kafka_password": schema.StringAttribute{
				Optional:            true,
				Sensitive:           true,
				MarkdownDescription: "Optional Kafka password to inject into ingestionConfig.streamIngestionConfig.streamConfigMaps.sasl.jaas.config. Stored in Terraform state; prefer `kafka_password_wo`.",
				DeprecationMessage:  "Use kafka_password_wo and kafka_password_wo_version (Terraform 1.11+) so the password is not stored in state.",
			},
			"kafka_password_wo": schema.StringAttribute{
				Optional:            true,
				Sensitive:           true,
				WriteOnly:           true,
				MarkdownDescription: "Write-only Kafka password, never stored in state (Terraform 1.11+). Injected into sasl.jaas.config on every create and update; bump `kafka_password_wo_version` to push a new value.",
				Validators: []validator.String{
					stringvalidator.ConflictsWith(path.MatchRoot("kafka_password")),
					stringvalidator.AlsoRequires(path.MatchRoot("kafka_password_wo_version")),
				},
			},
			"kafka_password_wo_version": schema.Int64Attribute{
				Optional:            true,
				MarkdownDescription: "Change this value to apply a new `kafka_password_wo`.",
				Validators: []validator.Int64{
					int64validator.AlsoRequires(path.MatchRoot("kafka_password_wo")),
				},
			},
			"sasl_jaas_config": schema.StringAttribute{
				Computed:            true,
				Sensitive:           true,
				MarkdownDescription: "Computed sensitive value containing the injected sasl.jaas.config when kafka_username and kafka_password are provided. Null when `kafka_password_wo` is used.",
				PlanModifiers: []planmodifier.String{
					SaslJaasConfigPlanModifier(),
				},
			},
		},
	}
}

func (r *TableResource) Configure(ctx context.Context, req resource.ConfigureRequest, resp *resource.ConfigureResponse) {
	if req.ProviderData == nil {
		return
	}

	client, ok := req.ProviderData.(*client.PinotClient)
	if !ok {
		resp.Diagnostics.AddError(
			"Unexpected Resource Configure Type",
			fmt.Sprintf("Expected *client.PinotClient, got: %T", req.ProviderData),
		)
		return
	}

	r.client = client
}

// ValidateConfig checks that table_config's tableName and tableType match
// table_name/table_type, so a mismatch fails at plan rather than at apply.
// Unknown values are skipped.
func (r *TableResource) ValidateConfig(ctx context.Context, req resource.ValidateConfigRequest, resp *resource.ValidateConfigResponse) {
	var data TableResourceModel
	resp.Diagnostics.Append(req.Config.Get(ctx, &data)...)
	if resp.Diagnostics.HasError() || data.TableName.IsUnknown() || data.TableType.IsUnknown() ||
		data.TableConfig.IsUnknown() || data.TableConfig.IsNull() {
		return
	}

	var tableConfig TableConfig
	if data.TableConfig.Unmarshal(&tableConfig).HasError() {
		return // invalid JSON is reported by the attribute's own type validation
	}
	fullTableName := joinTableID(data.TableName.ValueString(), data.TableType.ValueString())
	if tn, _ := tableConfig["tableName"].(string); tn != fullTableName {
		resp.Diagnostics.AddAttributeError(
			path.Root("table_config"),
			"Table Name Mismatch",
			fmt.Sprintf("The table configuration tableName must be %s", fullTableName),
		)
	}
	if tt, _ := tableConfig["tableType"].(string); !strings.EqualFold(tt, data.TableType.ValueString()) {
		resp.Diagnostics.AddAttributeError(
			path.Root("table_config"),
			"Table Type Mismatch",
			fmt.Sprintf("The table configuration tableType must be %s", strings.ToUpper(data.TableType.ValueString())),
		)
	}
}

func (r *TableResource) Create(ctx context.Context, req resource.CreateRequest, resp *resource.CreateResponse) {
	var data TableResourceModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &data)...)
	if resp.Diagnostics.HasError() {
		return
	}

	tableConfig, diags := tableConfigToSend(ctx, req.Config, &data)
	resp.Diagnostics.Append(diags...)
	if resp.Diagnostics.HasError() {
		return
	}
	fullTableName := joinTableID(data.TableName.ValueString(), data.TableType.ValueString())

	// Create table via API (passthrough JSON).
	if err := r.client.CreateTable(ctx, tableConfig); err != nil {
		resp.Diagnostics.AddError(
			"Error Creating Pinot Table",
			"Could not create table, unexpected error: "+err.Error(),
		)
		return
	}

	resp.Diagnostics.Append(setTableConfigState(&data, tableConfig)...)
	data.ID = types.StringValue(fullTableName)

	resp.Diagnostics.Append(resp.State.Set(ctx, &data)...)
}

func (r *TableResource) Read(ctx context.Context, req resource.ReadRequest, resp *resource.ReadResponse) {
	var data TableResourceModel
	resp.Diagnostics.Append(req.State.Get(ctx, &data)...)
	if resp.Diagnostics.HasError() {
		return
	}

	// Get table configuration from API by suffixed ID.
	tableConfig, err := r.client.GetTable(ctx, data.ID.ValueString())
	if err != nil {
		if client.IsNotFound(err) {
			resp.State.RemoveResource(ctx)
			return
		}
		resp.Diagnostics.AddError(
			"Error Reading Pinot Table",
			"Could not read table ID "+data.ID.ValueString()+": "+err.Error(),
		)
		return
	}

	// Normalize and store the table configuration JSON.
	// Remove sasl.jaas.config so we don't store the secret inside table_config,
	// then reconcile the controller response against the shape the user manages
	// (prior state). The controller stamps dozens of default fields onto every
	// table it stores — non-null ones like tableIndexConfig.optimizeNoDictStats-
	// Collection=false and null ones like fieldConfigList[*].tierOverwrites —
	// none of which appear in the user's HCL. Reconciling to the prior-state
	// shape drops those so they don't perma-diff, while keeping the user's keys
	// (values pulled from the server) so genuine drift is still detected.
	cleanServer := removeSaslJaasFromTableConfig(tableConfig)
	cleanForState := reconcileTableStateShape(cleanServer, data.TableConfig.ValueString())
	configJSON, err := json.Marshal(cleanForState)
	if err != nil {
		resp.Diagnostics.AddError(
			"Error Marshaling Table Config",
			"Could not marshal table configuration to JSON: "+err.Error(),
		)
		return
	}

	data.TableConfig = jsontypes.NewNormalizedValue(string(configJSON))

	// sasl_jaas_config is a Computed sensitive attribute set during Create/Update
	// from kafka_username + kafka_password (null with kafka_password_wo). Pinot
	// does not return secrets, so we
	// preserve whatever's already in state rather than clobbering it to null —
	// otherwise every apply would show a synthetic "+ sasl_jaas_config" diff.
	resp.Diagnostics.Append(resp.State.Set(ctx, &data)...)
}

func (r *TableResource) Update(ctx context.Context, req resource.UpdateRequest, resp *resource.UpdateResponse) {
	var data TableResourceModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &data)...)
	if resp.Diagnostics.HasError() {
		return
	}

	tableConfig, diags := tableConfigToSend(ctx, req.Config, &data)
	resp.Diagnostics.Append(diags...)
	if resp.Diagnostics.HasError() {
		return
	}
	fullTableName := joinTableID(data.TableName.ValueString(), data.TableType.ValueString())

	// Update via API (passthrough JSON).
	if err := r.client.UpdateTable(ctx, fullTableName, tableConfig); err != nil {
		resp.Diagnostics.AddError(
			"Error Updating Pinot Table",
			"Could not update table, unexpected error: "+err.Error(),
		)
		return
	}

	// Always reload segments after a successful update.
	if err := r.client.ReloadTable(ctx, data.TableName.ValueString(), data.TableType.ValueString()); err != nil {
		resp.Diagnostics.AddWarning(
			"Pinot Segment Reload Failed",
			fmt.Sprintf("Updated table %s but segment reload failed: %v", fullTableName, err),
		)
	}

	resp.Diagnostics.Append(setTableConfigState(&data, tableConfig)...)

	resp.Diagnostics.Append(resp.State.Set(ctx, &data)...)
}

func (r *TableResource) Delete(ctx context.Context, req resource.DeleteRequest, resp *resource.DeleteResponse) {
	var data TableResourceModel
	resp.Diagnostics.Append(req.State.Get(ctx, &data)...)
	if resp.Diagnostics.HasError() {
		return
	}

	// Prefer attributes; fall back to parsing ID if needed.
	logical := strings.TrimSpace(data.TableName.ValueString())
	typ := strings.ToUpper(strings.TrimSpace(data.TableType.ValueString()))
	if logical == "" || typ == "" {
		l, t := splitTableID(data.ID.ValueString())
		if logical == "" {
			logical = l
		}
		if typ == "" {
			typ = t
		}
	}
	if logical == "" || typ == "" {
		resp.Diagnostics.AddError(
			"Error Deleting Pinot Table",
			"Missing table_name or table_type; cannot compute DELETE endpoint.",
		)
		return
	}

	if err := r.client.DeleteTableByLogical(ctx, logical, typ); err != nil {
		resp.Diagnostics.AddError(
			"Error Deleting Pinot Table",
			fmt.Sprintf("Could not delete table %s_%s: %v", logical, typ, err),
		)
		return
	}
}

func (r *TableResource) ImportState(ctx context.Context, req resource.ImportStateRequest, resp *resource.ImportStateResponse) {
	// Import ID format: "tableName_TYPE"
	logical, typ := splitTableID(req.ID)
	if logical == "" || typ == "" {
		resp.Diagnostics.AddError(
			"Invalid Import ID",
			"Import ID must be in format: tableName_TYPE (e.g., myTable_OFFLINE or myTable_REALTIME)",
		)
		return
	}

	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("id"), joinTableID(logical, typ))...)
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("table_name"), logical)...)
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("table_type"), typ)...)
}

// ---- helpers ----

// splitTableID parses IDs like "mytable_OFFLINE" / "mytable_REALTIME".
func splitTableID(id string) (logical, typ string) {
	switch {
	case strings.HasSuffix(id, "_OFFLINE"):
		return strings.TrimSuffix(id, "_OFFLINE"), "OFFLINE"
	case strings.HasSuffix(id, "_REALTIME"):
		return strings.TrimSuffix(id, "_REALTIME"), "REALTIME"
	default:
		return id, ""
	}
}

// joinTableID builds "logical_TYPE" for state ID.
func joinTableID(logical, typ string) string {
	logical = strings.TrimSpace(logical)
	typ = strings.ToUpper(strings.TrimSpace(typ))
	if logical == "" || typ == "" {
		return logical
	}
	return fmt.Sprintf("%s_%s", logical, typ)
}

// jaasEscape escapes characters that would otherwise terminate the quoted
// JAAS string (`"` and `\`). Without this, a credential containing either of
// those characters silently produces a malformed config that the broker rejects.
func jaasEscape(s string) string {
	r := strings.NewReplacer(`\`, `\\`, `"`, `\"`)
	return r.Replace(s)
}

// buildSaslJaas constructs the sasl.jaas.config string for Kafka SCRAM.
func buildSaslJaas(username, password string) string {
	return fmt.Sprintf(`org.apache.kafka.common.security.scram.ScramLoginModule required username="%s" password="%s";`, jaasEscape(username), jaasEscape(password))
}

// injectKafkaSasl injects sasl.jaas.config into the provided tableConfig payload that will be sent to Pinot.
// It supports both shapes: streamConfigMaps may be either a map[string]interface{} or []interface{} of maps.
// When creating new value we prefer the list-of-maps shape.
func injectKafkaSasl(tableConfig *TableConfig, sasl string) {
	if tableConfig == nil {
		return
	}

	ingestion, _ := (*tableConfig)["ingestionConfig"].(map[string]interface{})
	if ingestion == nil {
		ingestion = map[string]interface{}{}
		(*tableConfig)["ingestionConfig"] = ingestion
	}

	streamIngestion, _ := ingestion["streamIngestionConfig"].(map[string]interface{})
	if streamIngestion == nil {
		streamIngestion = map[string]interface{}{}
		ingestion["streamIngestionConfig"] = streamIngestion
	}

	switch v := streamIngestion["streamConfigMaps"].(type) {
	case map[string]interface{}:
		v["sasl.jaas.config"] = sasl
		streamIngestion["streamConfigMaps"] = v
	case []interface{}:
		if len(v) == 0 {
			m := map[string]interface{}{"sasl.jaas.config": sasl}
			streamIngestion["streamConfigMaps"] = []interface{}{m}
		} else {
			firstMap, ok := v[0].(map[string]interface{})
			if !ok {
				m := map[string]interface{}{"sasl.jaas.config": sasl}
				v[0] = m
				streamIngestion["streamConfigMaps"] = v
			} else {
				firstMap["sasl.jaas.config"] = sasl
			}
		}
	default:
		m := map[string]interface{}{"sasl.jaas.config": sasl}
		streamIngestion["streamConfigMaps"] = []interface{}{m}
	}
}

// removeSaslJaasFromTableConfig returns a copy of the table config with sasl.jaas.config removed entirely
// from any streamConfigMaps shape. This prevents storing the secret inside table_config in state.
func removeSaslJaasFromTableConfig(input TableConfig) TableConfig {
	if input == nil {
		return nil
	}

	// shallow copy top-level
	out := make(TableConfig)
	for k, v := range input {
		out[k] = v
	}

	ingestion, ok := out["ingestionConfig"].(map[string]interface{})
	if !ok || ingestion == nil {
		return out
	}
	// copy ingestion map
	newIngestion := make(map[string]interface{})
	for k, v := range ingestion {
		newIngestion[k] = v
	}
	out["ingestionConfig"] = newIngestion

	streamIngestion, ok := newIngestion["streamIngestionConfig"].(map[string]interface{})
	if !ok || streamIngestion == nil {
		return out
	}
	newStreamIngestion := make(map[string]interface{})
	for k, v := range streamIngestion {
		newStreamIngestion[k] = v
	}
	newIngestion["streamIngestionConfig"] = newStreamIngestion

	// Handle map shape
	if scm, ok := newStreamIngestion["streamConfigMaps"].(map[string]interface{}); ok && scm != nil {
		newScm := make(map[string]interface{})
		for k, v := range scm {
			if k == "sasl.jaas.config" {
				continue
			}
			newScm[k] = v
		}
		newStreamIngestion["streamConfigMaps"] = newScm
		return out
	}

	// Handle list-of-maps shape
	if scmList, ok := newStreamIngestion["streamConfigMaps"].([]interface{}); ok && scmList != nil {
		newList := make([]interface{}, len(scmList))
		for i, el := range scmList {
			if m, ok := el.(map[string]interface{}); ok && m != nil {
				newMap := make(map[string]interface{})
				for k, v := range m {
					if k == "sasl.jaas.config" {
						continue
					}
					newMap[k] = v
				}
				newList[i] = newMap
			} else {
				// leave non-map elements untouched
				newList[i] = el
			}
		}
		newStreamIngestion["streamConfigMaps"] = newList
	}

	return out
}

func buildSaslIfProvided(data *TableResourceModel) (string, error) {
	password := data.KafkaPassword
	if password.IsNull() {
		password = data.KafkaPasswordWO
	}
	if data.KafkaUsername.IsNull() && password.IsNull() {
		return "", nil
	}

	if data.KafkaUsername.IsNull() || password.IsNull() {
		return "", fmt.Errorf("kafka_username and kafka_password (or kafka_password_wo) must be provided together")
	}

	username := data.KafkaUsername.ValueString()
	if strings.TrimSpace(username) == "" || strings.TrimSpace(password.ValueString()) == "" {
		return "", fmt.Errorf("kafka_username and kafka_password (or kafka_password_wo) must be non-empty")
	}

	return buildSaslJaas(username, password.ValueString()), nil
}

// tableConfigToSend decodes table_config (as a passthrough map, keeping every
// field) and injects the sasl.jaas.config built from kafka_username and
// kafka_password or kafka_password_wo. The write-only password is read from
// config, which Terraform sends on every apply. It also sets sasl_jaas_config,
// which stays null for the write-only password so it never reaches state.
func tableConfigToSend(ctx context.Context, config tfsdk.Config, data *TableResourceModel) (TableConfig, diag.Diagnostics) {
	var tableConfig TableConfig
	diags := data.TableConfig.Unmarshal(&tableConfig)
	diags.Append(config.GetAttribute(ctx, path.Root("kafka_password_wo"), &data.KafkaPasswordWO)...)
	if diags.HasError() {
		return nil, diags
	}

	sasl, err := buildSaslIfProvided(data)
	if err != nil {
		diags.AddError("Kafka Credentials Incomplete", err.Error())
		return nil, diags
	}
	data.SaslJaasConfig = types.StringNull()
	if sasl != "" {
		injectKafkaSasl(&tableConfig, sasl)
		if data.KafkaPasswordWO.IsNull() {
			data.SaslJaasConfig = types.StringValue(sasl)
		}
	}
	return tableConfig, diags
}

// setTableConfigState stores the sent table config as table_config, without
// sasl.jaas.config (that lives in sasl_jaas_config, if anywhere).
func setTableConfigState(data *TableResourceModel, tableConfig TableConfig) diag.Diagnostics {
	var diags diag.Diagnostics
	configJSON, err := json.Marshal(removeSaslJaasFromTableConfig(tableConfig))
	if err != nil {
		diags.AddError("Error Marshaling Table Config",
			"Could not marshal table configuration to JSON for state: "+err.Error())
		return diags
	}
	data.TableConfig = jsontypes.NewNormalizedValue(string(configJSON))
	return diags
}
