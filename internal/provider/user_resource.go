// internal/provider/user_resource.go
package provider

import (
	"context"
	"fmt"
	"strings"

	"github.com/hashicorp/terraform-plugin-framework-validators/int64validator"
	"github.com/hashicorp/terraform-plugin-framework-validators/stringvalidator"
	"github.com/hashicorp/terraform-plugin-framework/diag"
	"github.com/hashicorp/terraform-plugin-framework/path"
	"github.com/hashicorp/terraform-plugin-framework/resource"
	rschema "github.com/hashicorp/terraform-plugin-framework/resource/schema"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/planmodifier"
	"github.com/hashicorp/terraform-plugin-framework/resource/schema/stringplanmodifier"
	"github.com/hashicorp/terraform-plugin-framework/schema/validator"
	"github.com/hashicorp/terraform-plugin-framework/types"
	"terraform-provider-pinot/internal/client"
)

var _ resource.Resource = &UserResource{}
var _ resource.ResourceWithImportState = &UserResource{}

type UserResource struct {
	client *client.PinotClient
}

type UserResourceModel struct {
	ID                types.String `tfsdk:"id"`
	Username          types.String `tfsdk:"username"`
	Password          types.String `tfsdk:"password"`
	PasswordWO        types.String `tfsdk:"password_wo"`
	PasswordWOVersion types.Int64  `tfsdk:"password_wo_version"`
	Component         types.String `tfsdk:"component"`
	Role              types.String `tfsdk:"role"`
	Tables            types.List   `tfsdk:"tables"`      // []string
	Permissions       types.List   `tfsdk:"permissions"` // []string
}

func NewUserResource() resource.Resource { return &UserResource{} }

func (r *UserResource) Metadata(_ context.Context, req resource.MetadataRequest, resp *resource.MetadataResponse) {
	resp.TypeName = req.ProviderTypeName + "_user"
}

func (r *UserResource) Schema(_ context.Context, _ resource.SchemaRequest, resp *resource.SchemaResponse) {
	resp.Schema = rschema.Schema{
		MarkdownDescription: "Manages a Pinot User via the Controller `/users` API.",
		Attributes: map[string]rschema.Attribute{
			"id": rschema.StringAttribute{
				Computed:            true,
				MarkdownDescription: "Resource identifier in the form `username|component`. Pinot users are uniquely keyed by both.",
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.UseStateForUnknown(),
				},
			},
			"username": rschema.StringAttribute{
				Required:            true,
				MarkdownDescription: "User name.",
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.RequiresReplace(),
				},
			},
			"password": rschema.StringAttribute{
				Optional:            true,
				Sensitive:           true,
				MarkdownDescription: "Password, stored in Terraform state. Prefer `password_wo`. Omit on update to keep the existing password.",
				DeprecationMessage:  "Use password_wo and password_wo_version (Terraform 1.11+) so the password is not stored in state.",
			},
			"password_wo": rschema.StringAttribute{
				Optional:            true,
				Sensitive:           true,
				WriteOnly:           true,
				MarkdownDescription: "Write-only password, never stored in state (Terraform 1.11+). Changes are applied only when `password_wo_version` changes.",
				Validators: []validator.String{
					stringvalidator.ConflictsWith(path.MatchRoot("password")),
					stringvalidator.AlsoRequires(path.MatchRoot("password_wo_version")),
				},
			},
			"password_wo_version": rschema.Int64Attribute{
				Optional:            true,
				MarkdownDescription: "Change this value to apply a new `password_wo`.",
				Validators: []validator.Int64{
					int64validator.AlsoRequires(path.MatchRoot("password_wo")),
				},
			},
			"component": rschema.StringAttribute{
				Required:            true,
				MarkdownDescription: "Pinot component: `CONTROLLER`, `BROKER`, or `SERVER`.",
				Validators: []validator.String{
					stringvalidator.OneOf("CONTROLLER", "BROKER", "SERVER"),
				},
				PlanModifiers: []planmodifier.String{
					stringplanmodifier.RequiresReplace(),
				},
			},
			"role": rschema.StringAttribute{
				Required:            true,
				MarkdownDescription: "Role: typically `ADMIN` or `USER`.",
				Validators: []validator.String{
					stringvalidator.OneOf("ADMIN", "USER"),
				},
			},
			"tables": rschema.ListAttribute{
				ElementType:         types.StringType,
				Optional:            true,
				MarkdownDescription: "Tables this user applies to (e.g. `ALL`, `DUAL`, ...).",
			},
			"permissions": rschema.ListAttribute{
				ElementType:         types.StringType,
				Required:            true,
				MarkdownDescription: "Permissions (e.g. `READ`, `CREATE`, `UPDATE`, `DELETE`).",
			},
		},
	}
}

func (r *UserResource) Configure(_ context.Context, req resource.ConfigureRequest, resp *resource.ConfigureResponse) {
	if req.ProviderData == nil {
		return
	}
	c, ok := req.ProviderData.(*client.PinotClient)
	if !ok {
		resp.Diagnostics.AddError(
			"Unexpected Resource Configure Type",
			fmt.Sprintf("Expected *client.PinotClient, got: %T", req.ProviderData),
		)
		return
	}
	r.client = c
}

func (r *UserResource) Create(ctx context.Context, req resource.CreateRequest, resp *resource.CreateResponse) {
	var data UserResourceModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &data)...)
	if resp.Diagnostics.HasError() {
		return
	}

	resp.Diagnostics.Append(req.Config.GetAttribute(ctx, path.Root("password_wo"), &data.PasswordWO)...)
	password := data.Password
	if password.IsNull() {
		password = data.PasswordWO
	}
	if password.ValueString() == "" {
		resp.Diagnostics.AddError("Missing password", "Creating a Pinot user requires a non-empty `password` or `password_wo`.")
		return
	}

	tables := toStringSlice(ctx, &resp.Diagnostics, data.Tables)
	perms := toStringSlice(ctx, &resp.Diagnostics, data.Permissions)
	if resp.Diagnostics.HasError() {
		return
	}

	payload := client.PinotUser{
		Username:    data.Username.ValueString(),
		Password:    password.ValueString(),
		Component:   data.Component.ValueString(),
		Role:        data.Role.ValueString(),
		Tables:      tables,
		Permissions: perms,
	}

	if err := r.client.CreateUser(ctx, payload); err != nil {
		resp.Diagnostics.AddError("Error Creating Pinot User", err.Error())
		return
	}

	u, err := r.client.GetUser(ctx, payload.Username, payload.Component)
	if err != nil {
		u = &payload // created, but not readable back yet
	}
	resp.Diagnostics.Append(setUserModel(ctx, &data, u)...)
	resp.Diagnostics.Append(resp.State.Set(ctx, &data)...)
}

func (r *UserResource) Read(ctx context.Context, req resource.ReadRequest, resp *resource.ReadResponse) {
	var data UserResourceModel
	resp.Diagnostics.Append(req.State.Get(ctx, &data)...)
	if resp.Diagnostics.HasError() {
		return
	}

	u, err := r.client.GetUser(ctx, data.Username.ValueString(), data.Component.ValueString())
	if err != nil {
		if client.IsNotFound(err) {
			resp.State.RemoveResource(ctx)
			return
		}
		resp.Diagnostics.AddError("Error Reading Pinot User",
			fmt.Sprintf("Could not read user %q: %v", data.Username.ValueString(), err))
		return
	}

	resp.Diagnostics.Append(setUserModel(ctx, &data, u)...)
	resp.Diagnostics.Append(resp.State.Set(ctx, &data)...)
}

func (r *UserResource) Update(ctx context.Context, req resource.UpdateRequest, resp *resource.UpdateResponse) {
	var plan UserResourceModel
	resp.Diagnostics.Append(req.Plan.Get(ctx, &plan)...)
	if resp.Diagnostics.HasError() {
		return
	}

	var state UserResourceModel
	resp.Diagnostics.Append(req.State.Get(ctx, &state)...)
	if resp.Diagnostics.HasError() {
		return
	}

	tables := toStringSlice(ctx, &resp.Diagnostics, plan.Tables)
	perms := toStringSlice(ctx, &resp.Diagnostics, plan.Permissions)
	if resp.Diagnostics.HasError() {
		return
	}

	payload := client.PinotUser{
		Username:    plan.Username.ValueString(),
		Component:   plan.Component.ValueString(),
		Role:        plan.Role.ValueString(),
		Tables:      tables,
		Permissions: perms,
	}
	// A new password is the legacy `password` changing or a bumped
	// `password_wo_version`; with none, UpdateUser keeps the current one.
	newPassword := ""
	if !plan.Password.Equal(state.Password) {
		newPassword = plan.Password.ValueString()
	}
	if !plan.PasswordWOVersion.Equal(state.PasswordWOVersion) {
		resp.Diagnostics.Append(req.Config.GetAttribute(ctx, path.Root("password_wo"), &plan.PasswordWO)...)
		newPassword = plan.PasswordWO.ValueString()
	}

	if err := r.client.UpdateUser(ctx, payload, newPassword); err != nil {
		resp.Diagnostics.AddError("Error Updating Pinot User", err.Error())
		return
	}

	resp.Diagnostics.Append(resp.State.Set(ctx, &plan)...)
}

func (r *UserResource) Delete(ctx context.Context, req resource.DeleteRequest, resp *resource.DeleteResponse) {
	var data UserResourceModel
	resp.Diagnostics.Append(req.State.Get(ctx, &data)...)
	if resp.Diagnostics.HasError() {
		return
	}
	if err := r.client.DeleteUserWithComponent(ctx,
		data.Username.ValueString(),
		data.Component.ValueString(),
	); err != nil {
		resp.Diagnostics.AddError("Error Deleting Pinot User", err.Error())
		return
	}
}

func (r *UserResource) ImportState(ctx context.Context, req resource.ImportStateRequest, resp *resource.ImportStateResponse) {
	parts := strings.SplitN(req.ID, "|", 2)
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		resp.Diagnostics.AddError(
			"Invalid Import ID",
			"Import ID must be in format: username|component (e.g., admin|CONTROLLER). "+
				"Pinot identifies users by both username and component.",
		)
		return
	}
	username, component := parts[0], strings.ToUpper(parts[1])
	// Validators don't run on import. Reject invalid components here so the
	// resource never enters state in a shape Read will then 404 on.
	if !isValidUserComponent(component) {
		resp.Diagnostics.AddError(
			"Invalid Import Component",
			fmt.Sprintf("Component %q is not recognized. Must be one of: CONTROLLER, BROKER, SERVER.", parts[1]),
		)
		return
	}
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("username"), username)...)
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("component"), component)...)
	resp.Diagnostics.Append(resp.State.SetAttribute(ctx, path.Root("id"), userID(username, component))...)
}

// userID returns the canonical resource id for a Pinot user. Pinot keys users
// by (username, component), so encoding both keeps state IDs unique even when
// the same username exists for multiple components.
func userID(username, component string) string {
	return username + "|" + component
}

func isValidUserComponent(component string) bool {
	switch component {
	case "CONTROLLER", "BROKER", "SERVER":
		return true
	default:
		return false
	}
}

/* ---------- helpers ---------- */

func toStringSlice(ctx context.Context, diags *diag.Diagnostics, l types.List) []string {
	if l.IsNull() || l.IsUnknown() {
		return nil
	}
	var out []string
	diags.Append(l.ElementsAs(ctx, &out, false)...)
	return out
}

// setUserModel copies what Pinot returns for a user into the model.
func setUserModel(ctx context.Context, data *UserResourceModel, u *client.PinotUser) diag.Diagnostics {
	var diags diag.Diagnostics
	data.ID = types.StringValue(userID(u.Username, u.Component))
	data.Username = types.StringValue(u.Username)
	data.Component = types.StringValue(u.Component)
	data.Role = types.StringValue(u.Role)
	var d diag.Diagnostics
	data.Tables, d = types.ListValueFrom(ctx, types.StringType, u.Tables)
	diags.Append(d...)
	data.Permissions, d = types.ListValueFrom(ctx, types.StringType, u.Permissions)
	diags.Append(d...)
	return diags
}
