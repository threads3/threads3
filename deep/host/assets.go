package host

import (
	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/assets"
)

// DefinitionAsset encodes def as an agent asset. The data is exactly
// Definition.CanonicalJSON, so the content digest assigned by every asset
// store is Definition.Digest.
func DefinitionAsset(def agent.Definition) assets.Asset {
	return assets.Asset{
		Kind:      string(assets.KindAgent),
		Name:      def.Name,
		MediaType: "application/json",
		Data:      def.CanonicalJSON(),
	}
}
