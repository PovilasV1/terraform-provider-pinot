package provider

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/terraform-plugin-testing/helper/acctest"
	"github.com/hashicorp/terraform-plugin-testing/helper/resource"
	"github.com/hashicorp/terraform-plugin-testing/plancheck"
	"github.com/hashicorp/terraform-plugin-testing/terraform"
	"github.com/hashicorp/terraform-plugin-testing/tfversion"
)

const defaultTruncateLen = 256

func TestAccPinotTable_basic(t *testing.T) {
	rName := acctest.RandStringFromCharSet(10, acctest.CharSetAlphaNum)

	resource.Test(t, resource.TestCase{
		PreCheck:                 func() { testAccPreCheck(t) },
		ProtoV6ProviderFactories: testAccProtoV6ProviderFactories,
		CheckDestroy:             testAccCheckPinotTableDestroy,
		Steps: []resource.TestStep{
			{
				Config: testAccPinotTableConfig_basic(rName),
				Check: resource.ComposeTestCheckFunc(
					testAccCheckPinotTableExists("pinot_table.test"),
					resource.TestCheckResourceAttr("pinot_table.test", "table_name", rName),
					resource.TestCheckResourceAttr("pinot_table.test", "table_type", "OFFLINE"),
					resource.TestCheckResourceAttrSet("pinot_table.test", "table_config"),
				),
			},
			{
				ResourceName:      "pinot_table.test",
				ImportState:       true,
				ImportStateVerify: true,
				// Import has no prior state to reconcile against, so it stores the
				// controller's full normalized config (a superset of a reconciled
				// apply-state, and version-dependent — newer Pinot releases stamp
				// extra tableIndexConfig keys). Byte-equality on the JSON blob can't
				// hold across versions; id/table_name/table_type are still verified.
				ImportStateVerifyIgnore: []string{"table_config"},
			},
		},
	})
}

func TestAccPinotTable_realtime(t *testing.T) {
	// Gate this test unless specifically enabled (requires Kafka etc.)
	if os.Getenv("PINOT_TEST_REALTIME") == "" {
		t.Skip("set PINOT_TEST_REALTIME=1 to run realtime acceptance test (requires Kafka)")
	}

	rName := acctest.RandStringFromCharSet(10, acctest.CharSetAlphaNum)

	resource.Test(t, resource.TestCase{
		PreCheck:                 func() { testAccPreCheck(t) },
		ProtoV6ProviderFactories: testAccProtoV6ProviderFactories,
		CheckDestroy:             testAccCheckPinotTableDestroy,
		Steps: []resource.TestStep{
			{
				Config: testAccPinotTableConfig_realtime(rName),
				Check: resource.ComposeTestCheckFunc(
					testAccCheckPinotTableExists("pinot_table.test"),
					resource.TestCheckResourceAttr("pinot_table.test", "table_type", "REALTIME"),
				),
			},
		},
	})
}

// TestAccPinotTable_kafkaPasswordWO: Pinot gets the JAAS config built from
// kafka_password_wo, rotating it via the version pushes the new password, and
// state holds neither the password nor sasl_jaas_config.
func TestAccPinotTable_kafkaPasswordWO(t *testing.T) {
	if os.Getenv("PINOT_TEST_REALTIME") == "" {
		t.Skip("set PINOT_TEST_REALTIME=1 to run realtime acceptance test (requires Kafka)")
	}

	rName := acctest.RandStringFromCharSet(10, acctest.CharSetAlphaNum)
	pwd1 := "kafka1-" + acctest.RandStringFromCharSet(8, acctest.CharSetAlphaNum)
	pwd2 := "kafka2-" + acctest.RandStringFromCharSet(8, acctest.CharSetAlphaNum)

	resource.Test(t, resource.TestCase{
		PreCheck:                 func() { testAccPreCheck(t) },
		TerraformVersionChecks:   []tfversion.TerraformVersionCheck{tfversion.SkipBelow(tfversion.Version1_11_0)},
		ProtoV6ProviderFactories: testAccProtoV6ProviderFactories,
		CheckDestroy:             testAccCheckPinotTableDestroy,
		Steps: []resource.TestStep{
			{
				Config: testAccPinotTableConfig_kafkaWO(rName, pwd1, 1),
				Check:  testAccCheckKafkaPasswordWO(rName, pwd1),
			},
			{
				Config: testAccPinotTableConfig_kafkaWO(rName, pwd2, 2),
				Check:  testAccCheckKafkaPasswordWO(rName, pwd2),
			},
		},
	})
}

func testAccCheckKafkaPasswordWO(name, password string) resource.TestCheckFunc {
	return resource.ComposeTestCheckFunc(
		resource.TestCheckNoResourceAttr("pinot_table.test", "kafka_password_wo"),
		resource.TestCheckNoResourceAttr("pinot_table.test", "sasl_jaas_config"),
		resource.TestCheckResourceAttrWith("pinot_table.test", "table_config", func(v string) error {
			if strings.Contains(v, password) {
				return fmt.Errorf("table_config in state contains the Kafka password")
			}
			return nil
		}),
		func(*terraform.State) error {
			_, body, err := pinotGetTableRaw(name + "_REALTIME")
			if err != nil {
				return err
			}
			if !strings.Contains(body, "sasl.jaas.config") || !strings.Contains(body, password) {
				return fmt.Errorf("Pinot table config lacks the JAAS config with the current password: %s", truncate(body))
			}
			return nil
		},
	)
}

func testAccPinotTableConfig_kafkaWO(name, password string, version int) string {
	return fmt.Sprintf(pinotProviderBlock+`
resource "pinot_schema" "test" {
  schema_name = "%[1]s"
  schema = jsonencode({
    schemaName          = "%[1]s"
    dimensionFieldSpecs = [{ name = "userId", dataType = "STRING" }]
    dateTimeFieldSpecs  = [{ name = "timestamp", dataType = "LONG", format = "1:MILLISECONDS:EPOCH", granularity = "1:MILLISECONDS" }]
  })
}

resource "pinot_table" "test" {
  table_name                = "%[1]s"
  table_type                = "REALTIME"
  kafka_username            = "pinot"
  kafka_password_wo         = %[2]q
  kafka_password_wo_version = %[3]d
  depends_on                = [pinot_schema.test]

  table_config = jsonencode({
    tableName = "%[1]s_REALTIME"
    tableType = "REALTIME"
    segmentsConfig = {
      timeColumnName       = "timestamp"
      replication          = "1"
      replicasPerPartition = "1"
    }
    tenants          = { broker = "DefaultTenant", server = "DefaultTenant" }
    tableIndexConfig = { loadMode = "MMAP" }
    ingestionConfig = {
      streamIngestionConfig = {
        streamConfigMaps = [{
          "streamType"                      = "kafka"
          "stream.kafka.topic.name"         = "test-topic"
          "stream.kafka.decoder.class.name" = "org.apache.pinot.plugin.stream.kafka.KafkaJSONMessageDecoder"
          "stream.kafka.broker.list"        = "kafka:9092"
        }]
      }
    }
    metadata = { customConfigs = {} }
  })
}
`, name, password, version)
}

// TestPinotTable_validateConfig: table name/type mismatches with table_config
// fail at plan, before anything reaches Pinot.
func TestPinotTable_validateConfig(t *testing.T) {
	tests := []struct {
		name        string
		tableConfig string
		wantErr     string
	}{
		{name: "table name", tableConfig: `{ tableName = "other_OFFLINE", tableType = "OFFLINE" }`, wantErr: "Table Name Mismatch"},
		{name: "table type", tableConfig: `{ tableName = "orders_OFFLINE", tableType = "REALTIME" }`, wantErr: "Table Type Mismatch"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			testPlanFails(t, `
resource "pinot_table" "t" {
  table_name   = "orders"
  table_type   = "OFFLINE"
  table_config = jsonencode(`+tc.tableConfig+`)
}`, tc.wantErr)
		})
	}
}

// testPlanFails asserts that planning config fails with an error matching wantErr.
func testPlanFails(t *testing.T, config, wantErr string) {
	t.Helper()
	resource.UnitTest(t, resource.TestCase{
		ProtoV6ProviderFactories: testAccProtoV6ProviderFactories,
		Steps: []resource.TestStep{{
			Config:      pinotProviderBlock + config,
			PlanOnly:    true,
			ExpectError: regexp.MustCompile(wantErr),
		}},
	})
}

// TestAccPinotTable_noPermaDiff is the regression guard for the controller
// default-stamping perma-diff (see internal/provider/json_reconcile.go). It
// deliberately writes a *minimal* table config: tableIndexConfig carries only
// loadMode, segmentsConfig omits minimizeDataMovement, and every fieldConfigList
// entry sets tierOverwrites = null. Against any Pinot 1.4.x/1.5.x controller
// this makes the server stamp ~15 tableIndexConfig defaults (including
// optimizeNoDictStatsCollection), fieldConfigList defaults (indexTypes:[],
// indexes:null, tierOverwrites:null) and segmentsConfig.minimizeDataMovement.
//
// Both plan checks assert an EMPTY plan after apply+refresh — i.e. the reconcile
// dropped the controller-stamped keys and preserved the user's explicit nulls.
// Under the pre-fix provider this test fails with a non-empty plan.
func TestAccPinotTable_noPermaDiff(t *testing.T) {
	rName := acctest.RandStringFromCharSet(10, acctest.CharSetAlphaNum)

	resource.Test(t, resource.TestCase{
		PreCheck:                 func() { testAccPreCheck(t) },
		ProtoV6ProviderFactories: testAccProtoV6ProviderFactories,
		CheckDestroy:             testAccCheckPinotTableDestroy,
		Steps: []resource.TestStep{
			{
				Config: testAccPinotTableConfig_minimal(rName),
				Check: resource.ComposeTestCheckFunc(
					testAccCheckPinotTableExists("pinot_table.test"),
					resource.TestCheckResourceAttr("pinot_table.test", "table_type", "OFFLINE"),
				),
				// After apply + refresh the plan must be empty: the controller
				// stamped its defaults, and the provider must have reconciled
				// them away rather than surfacing a perma-diff.
				ConfigPlanChecks: resource.ConfigPlanChecks{
					PostApplyPostRefresh: []plancheck.PlanCheck{
						plancheck.ExpectEmptyPlan(),
					},
				},
			},
			{
				// Belt-and-suspenders: a standalone plan against the applied
				// state must also be empty.
				Config:             testAccPinotTableConfig_minimal(rName),
				PlanOnly:           true,
				ExpectNonEmptyPlan: false,
			},
		},
	})
}

func testAccPinotTableConfig_minimal(name string) string {
	return fmt.Sprintf(pinotProviderBlock+`
resource "pinot_schema" "test" {
  schema_name = "%[1]s"

  schema = jsonencode({
    schemaName = "%[1]s"

    dimensionFieldSpecs = [
      { name = "vhost", dataType = "STRING" }
    ]

    dateTimeFieldSpecs = [
      {
        name        = "timestamp"
        dataType    = "LONG"
        format      = "1:MILLISECONDS:EPOCH"
        granularity = "1:MILLISECONDS"
      }
    ]
  })
}

resource "pinot_table" "test" {
  table_name = "%[1]s"
  table_type = "OFFLINE"
  depends_on = [pinot_schema.test]

  table_config = jsonencode({
    tableName = "%[1]s_OFFLINE"
    tableType = "OFFLINE"

    segmentsConfig = {
      timeColumnName = "timestamp"
      replication    = "1"
    }

    tenants = {
      broker = "DefaultTenant"
      server = "DefaultTenant"
    }

    # Only loadMode — the controller stamps ~15 other defaults here.
    tableIndexConfig = {
      loadMode = "MMAP"
    }

    # Explicit nulls the controller returns as null and would otherwise be
    # stripped out of state, producing a "+ tierOverwrites = null" perma-diff.
    fieldConfigList = [
      { name = "timestamp", encodingType = "DICTIONARY", tierOverwrites = null },
      { name = "vhost", encodingType = "DICTIONARY", tierOverwrites = null },
    ]

    metadata = {}
  })
}
`, name)
}

// Common provider block so the provider is "explicitly configured".
// Values come from env vars inside the provider Configure().
// Keep this block empty unless you want to inject arguments directly.
const pinotProviderBlock = `
provider "pinot" {}
`

func testAccPinotTableConfig_basic(name string) string {
	return fmt.Sprintf(pinotProviderBlock+`
resource "pinot_schema" "test" {
  schema_name = "%[1]s"

  schema = jsonencode({
    schemaName                    = "%[1]s"
    enableColumnBasedNullHandling = false

    dimensionFieldSpecs = [
      {
        name      = "userId"
        dataType  = "STRING"
        fieldType = "DIMENSION"
      }
    ]

    metricFieldSpecs = [
      {
        name      = "count"
        dataType  = "LONG"
        fieldType = "METRIC"
      }
    ]

    dateTimeFieldSpecs = [
      {
        name        = "timestamp"
        dataType    = "LONG"
        format      = "1:MILLISECONDS:EPOCH"
        granularity = "1:HOURS"
        fieldType   = "DATE_TIME"
      }
    ]
  })
}

resource "pinot_table" "test" {
  table_name = "%[1]s"
  table_type = "OFFLINE"
  depends_on = [pinot_schema.test]

  table_config = jsonencode({
    tableName = "%[1]s_OFFLINE"
    tableType = "OFFLINE"

    segmentsConfig = {
      minimizeDataMovement = false
      timeColumnName       = "timestamp"
      timeType             = "MILLISECONDS"
      replication          = "1"
    }

    tenants = {
      broker = "DefaultTenant"
      server = "DefaultTenant"
    }

    tableIndexConfig = {
      aggregateMetrics                           = false
      autoGeneratedInvertedIndex                 = false
      columnMajorSegmentBuilderEnabled           = true
      createInvertedIndexDuringSegmentGeneration = false
      enableDefaultStarTree                      = false
      enableDynamicStarTreeCreation              = false
      noDictionarySizeRatioThreshold             = 0.85
      nullHandlingEnabled                        = false
      optimizeDictionary                         = false
      optimizeDictionaryForMetrics               = false
      optimizeDictionaryType                     = false
      rangeIndexVersion                          = 2
      loadMode                                   = "MMAP"
	  skipSegmentPreprocess                      = false
    }

    metadata = {
      customConfigs = {}
    }

    isDimTable = false
  })
}
`, name)
}

func testAccPinotTableConfig_realtime(name string) string {
	return fmt.Sprintf(pinotProviderBlock+`
resource "pinot_schema" "test" {
  schema_name = "%[1]s"

  schema = jsonencode({
    schemaName = "%[1]s"

    dimensionFieldSpecs = [
      {
        name     = "userId"
        dataType = "STRING"
      }
    ]

    metricFieldSpecs = [
      {
        name     = "count"
        dataType = "LONG"
      }
    ]

    dateTimeFieldSpecs = [
      {
        name        = "timestamp"
        dataType    = "LONG"
        format      = "1:MILLISECONDS:EPOCH"
        granularity = "1:HOURS"
      }
    ]
  })
}

resource "pinot_table" "test" {
  table_name = "%[1]s"
  table_type = "REALTIME"
  depends_on = [pinot_schema.test]

  table_config = jsonencode({
    tableName = "%[1]s_REALTIME"
    tableType = "REALTIME"

    segmentsConfig = {
      minimizeDataMovement = false
      timeColumnName       = "timestamp"
      timeType             = "MILLISECONDS"
      replication          = "1"
      replicasPerPartition = "1"
    }

    tenants = {
      broker = "DefaultTenant"
      server = "DefaultTenant"
    }

    tableIndexConfig = {
      aggregateMetrics                           = false
      autoGeneratedInvertedIndex                 = false
      columnMajorSegmentBuilderEnabled           = true
      createInvertedIndexDuringSegmentGeneration = false
      enableDefaultStarTree                      = false
      enableDynamicStarTreeCreation              = false
      noDictionarySizeRatioThreshold             = 0.85
      nullHandlingEnabled                        = false
      optimizeDictionary                         = false
      optimizeDictionaryForMetrics               = false
      optimizeDictionaryType                     = false
      rangeIndexVersion                          = 2
      loadMode                                   = "MMAP"
	  skipSegmentPreprocess                      = false

      streamConfigs = {
        "streamType"                           = "kafka"
        "stream.kafka.consumer.type"           = "simple"
        "stream.kafka.topic.name"              = "test-topic"
        "stream.kafka.decoder.class.name"      = "org.apache.pinot.plugin.stream.kafka.KafkaJSONMessageDecoder"
        "stream.kafka.broker.list"             = "kafka:9092"
        "realtime.segment.flush.threshold.rows" = "10000"
      }
    }

    metadata = {
      customConfigs = {}
    }

    isDimTable = false
  })
}
`, name)
}

func testAccCheckPinotTableExists(resourceName string) resource.TestCheckFunc {
	return func(s *terraform.State) error {
		rs, ok := s.RootModule().Resources[resourceName]
		if !ok {
			return fmt.Errorf("Not found: %s", resourceName)
		}
		if rs.Primary.ID == "" {
			return fmt.Errorf("No Table ID is set")
		}
		status, body, err := pinotGetTableRaw(rs.Primary.ID)
		if err != nil {
			return err
		}
		if status != http.StatusOK {
			return fmt.Errorf("expected table to exist, GET status %d (body: %s)", status, truncate(body))
		}
		// Basic sanity: the body should include the tableName.
		if !strings.Contains(body, `"tableName"`) || !strings.Contains(body, rs.Primary.ID) {
			return fmt.Errorf("unexpected GET body, could not confirm table exists: %s", truncate(body))
		}
		return nil
	}
}

func testAccCheckPinotTableDestroy(s *terraform.State) error {
	const (
		waitTotal = 60 * time.Second
		interval  = 3 * time.Second
	)

	deadline := time.Now().Add(waitTotal)

	for _, rs := range s.RootModule().Resources {
		if rs.Type != "pinot_table" {
			continue
		}

		// Poll until Pinot reports the table is gone or we time out.
		for {
			status, body, err := pinotGetTableRaw(rs.Primary.ID)
			if err != nil {
				return err
			}

			// 404: definitely gone
			if status == http.StatusNotFound {
				break
			}

			// Some Pinot versions return 200 but with an empty or placeholder body after delete.
			// Treat 200 without a valid tableName as "gone".
			if status == http.StatusOK && !looksLikeTableExists(body, rs.Primary.ID) {
				break
			}

			if time.Now().After(deadline) {
				return fmt.Errorf("table still exists after destroy wait: %s (last status %d; body: %s)", rs.Primary.ID, status, truncate(body))
			}
			time.Sleep(interval)
		}
	}
	return nil
}

// ---- HTTP helpers ----

func pinotGetTableRaw(id string) (int, string, error) {
	base := strings.TrimRight(os.Getenv("PINOT_CONTROLLER_URL"), "/")
	if base == "" {
		return 0, "", fmt.Errorf("PINOT_CONTROLLER_URL not set")
	}

	req, err := http.NewRequest(http.MethodGet, fmt.Sprintf("%s/tables/%s", base, id), nil)
	if err != nil {
		return 0, "", err
	}

	// Optional headers: DB + auth
	if db := strings.TrimSpace(os.Getenv("PINOT_DATABASE")); db != "" {
		req.Header.Set("Database", db)
	}
	if token := strings.TrimSpace(os.Getenv("PINOT_TOKEN")); token != "" {
		req.Header.Set("Authorization", "Basic "+token)
	} else if u, p := os.Getenv("PINOT_USERNAME"), os.Getenv("PINOT_PASSWORD"); u != "" || p != "" {
		req.SetBasicAuth(u, p)
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()

	var buf bytes.Buffer
	_, _ = io.Copy(&buf, resp.Body)
	return resp.StatusCode, buf.String(), nil
}

// looksLikeTableExists inspects JSON and decides if a real table config is present.
func looksLikeTableExists(body string, wantID string) bool {
	// Quick reject: empty or {} or [].
	b := strings.TrimSpace(body)
	if b == "" || b == "{}" || b == "[]" {
		return false
	}

	// Try to parse as a generic map and find tableName.
	var m map[string]any
	if err := json.Unmarshal([]byte(b), &m); err != nil {
		// If JSON is unparsable, fall back to substring heuristic.
		return strings.Contains(b, `"tableName"`) && strings.Contains(b, wantID)
	}

	// tableName present and matches?
	if tn, ok := m["tableName"].(string); ok && tn != "" {
		return strings.EqualFold(tn, wantID)
	}

	// Some controllers wrap under keys; final fallback is substring.
	return strings.Contains(b, `"tableName"`) && strings.Contains(b, wantID)
}

func truncate(s string) string {
	if len(s) <= defaultTruncateLen {
		return s
	}
	return s[:defaultTruncateLen] + "…"
}
