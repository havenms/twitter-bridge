package connector

import (
	_ "embed"
	"strings"
	"text/template"

	up "go.mau.fi/util/configupgrade"
	"gopkg.in/yaml.v3"
	"maunium.net/go/mautrix/event"

	"go.mau.fi/mautrix-twitter/pkg/commsync"
)

//go:embed example-config.yaml
var ExampleConfig string

type Config struct {
	DisplaynameTemplate   string `yaml:"displayname_template"`
	ConversationSyncLimit int    `yaml:"conversation_sync_limit"`
	CacheSession          bool   `yaml:"cache_session"`

	X bool `yaml:"x"`

	PinnedTag  event.RoomTag `yaml:"pinned_tag"`
	ArchiveTag event.RoomTag `yaml:"archive_tag"`

	LogRedactedLoginResponses bool `yaml:"log_redacted_login_responses"`

	// LinkGatewayURL is the CommSync Link gateway. Every X request goes
	// through it; with no value, every X request fails.
	LinkGatewayURL string `yaml:"link_gateway_url"`

	displaynameTemplate *template.Template `yaml:"-"`
}

type umConfig Config

func (c *Config) UnmarshalYAML(node *yaml.Node) error {
	err := node.Decode((*umConfig)(c))
	if err != nil {
		return err
	}
	return c.PostProcess()
}

func (c *Config) PostProcess() error {
	var err error
	c.displaynameTemplate, err = template.New("displayname").Parse(c.DisplaynameTemplate)
	if err != nil {
		return err
	}
	return commsync.ValidateGatewayURL(c.LinkGatewayURL)
}

func upgradeConfig(helper up.Helper) {
	helper.Copy(up.Str, "displayname_template")
	helper.Copy(up.Int, "conversation_sync_limit")
	helper.Copy(up.Bool, "cache_session")
	helper.Copy(up.Bool, "x")
	helper.Copy(up.Str|up.Null, "pinned_tag")
	helper.Copy(up.Str|up.Null, "archive_tag")
	helper.Copy(up.Bool, "log_redacted_login_responses")
	helper.Copy(up.Str, "link_gateway_url")
}

type DisplaynameParams struct {
	Username    string
	DisplayName string
}

func (c *Config) FormatDisplayname(username string, displayname string) string {
	var nameBuf strings.Builder
	err := c.displaynameTemplate.Execute(&nameBuf, &DisplaynameParams{
		Username:    username,
		DisplayName: displayname,
	})
	if err != nil {
		panic(err)
	}
	return nameBuf.String()
}

func (tc *TwitterConnector) GetConfig() (string, any, up.Upgrader) {
	return ExampleConfig, &tc.Config, &up.StructUpgrader{
		SimpleUpgrader: up.SimpleUpgrader(upgradeConfig),
		Base:           ExampleConfig,
	}
}
