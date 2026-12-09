package service

import (
	"context"
	"strings"
)

// CompositeWSTurnContext keeps the leased account when it can serve the new
// route under the same model and channel rules used for initial selection.
func (s *OpenAIGatewayService) CompositeWSTurnContext(ctx context.Context, route CompositeRouteDecision, account *Account) (context.Context, bool) {
	if !route.Matched || account == nil {
		return ctx, false
	}
	model := strings.TrimSpace(route.UpstreamModel)
	if model == "" {
		model = strings.TrimSpace(route.PublicModel)
	}
	routeCtx := WithCompositeRouteDecision(WithoutCompositeRouteContext(ctx), route)
	if isCompositePoolDecision(route) {
		if !openAICompositePoolAllowsAccount(routeCtx, account) {
			return ctx, false
		}
		if !CompositeAccountMeetsClaimTier(routeCtx, account, route.PublicModel) {
			return ctx, false
		}
		routeCtx = WithResolvedTargetPlatform(routeCtx, account.Platform)
	} else {
		if route.TargetPlatform != account.Platform {
			return ctx, false
		}
		if route.Source == CompositeRouteSourceAccount && !CompositeAccountMeetsClaimTier(routeCtx, account, route.PublicModel) {
			return ctx, false
		}
	}
	mapping, _ := s.ResolveChannelMappingAndRestrict(routeCtx, &route.GroupID, model)
	routeCtx = WithOpenAIForwardModel(routeCtx, mapping.MappedModel, false)
	if !account.IsSchedulableForModelWithContext(routeCtx, mapping.MappedModel) {
		return ctx, false
	}
	supportsModel := account.IsModelSupported(model) || account.IsModelSupported(mapping.MappedModel)
	if !supportsModel || s.checkChannelPricingRestriction(routeCtx, &route.GroupID, model) {
		return ctx, false
	}
	blocked := s.needsUpstreamChannelRestrictionCheck(routeCtx, &route.GroupID) &&
		s.isUpstreamModelRestrictedByChannel(routeCtx, route.GroupID, account, mapping.MappedModel, false)
	return routeCtx, !blocked
}
