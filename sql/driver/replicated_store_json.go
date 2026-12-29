//go:build !norepl

package driver

import (
	"errors"

	"github.com/thesyncim/vibedb/internal/repldriver/replstore"
	"github.com/thesyncim/vibejson"
)

const (
	maxReplicatedAuthorityJSONBytes = replstore.MaxAuthorityJSONBytes
	maxReplicatedBindingJSONBytes   = replstore.MaxBindingJSONBytes
	maxReplicatedLimitsJSONBytes    = replstore.MaxLimitsJSONBytes
	maxReplicatedSidecarsJSONBytes  = replstore.MaxSidecarsJSONBytes
	maxReplicatedRelationJSONBytes  = replstore.MaxRelationJSONBytes
	maxReplicatedStoreJSONBytes     = replstore.MaxStoreJSONBytes
)

type replicatedAuthorityVibe ReplicatedAuthorityProfile
type replicatedBindingVibe ReplicatedShardStoreBinding
type replicatedLimitsVibe ReplicatedShardStoreLimits
type replicatedRelationVibe ReplicatedShardRelationIdentity
type replicatedStoreIdentityVibe struct{ identity ReplicatedShardStoreIdentity }

func validateReplicatedAuthorityGrammar(a ReplicatedAuthorityProfile) error {
	return replstore.ValidateAuthorityGrammar(toRSAuthority(a))
}

func validateReplicatedRelationGrammar(r ReplicatedShardRelationIdentity) error {
	return replstore.ValidateRelationGrammar(replstoreValidationHost(), toRSRelation(r))
}

func (a ReplicatedAuthorityProfile) MarshalJSON() ([]byte, error) {
	if err := validateReplicatedAuthorityGrammar(a); err != nil {
		return nil, err
	}
	encoded := replicatedAuthorityVibe(a)
	return vibejson.Marshal(&encoded)
}

func (b ReplicatedShardStoreBinding) MarshalJSON() ([]byte, error) {
	if err := validateReplicatedShardStoreBinding(b); err != nil {
		return nil, err
	}
	encoded := replicatedBindingVibe(b)
	return vibejson.Marshal(&encoded)
}

func (l ReplicatedShardStoreLimits) MarshalJSON() ([]byte, error) {
	if err := validateReplicatedShardStoreLimits(l); err != nil {
		return nil, err
	}
	encoded := replicatedLimitsVibe(l)
	return vibejson.Marshal(&encoded)
}

func (r ReplicatedShardRelationIdentity) MarshalJSON() ([]byte, error) {
	if err := validateReplicatedRelationGrammar(r); err != nil {
		return nil, err
	}
	encoded := replicatedRelationVibe(r)
	return vibejson.Marshal(&encoded)
}

func (i ReplicatedShardStoreIdentity) MarshalJSON() ([]byte, error) {
	if err := validateReplicatedShardStoreIdentity(i); err != nil {
		return nil, err
	}
	encoded := replicatedStoreIdentityVibe{identity: i}
	return vibejson.Marshal(&encoded)
}

func (a *ReplicatedAuthorityProfile) UnmarshalJSON(data []byte) error {
	if len(data) > maxReplicatedAuthorityJSONBytes {
		return errors.New("vibedb: replicated authority profile exceeds its byte bound")
	}
	var decoded replicatedAuthorityVibe
	if err := vibejson.Unmarshal(data, &decoded); err != nil {
		return err
	}
	*a = ReplicatedAuthorityProfile(decoded)
	return nil
}

func (b *ReplicatedShardStoreBinding) UnmarshalJSON(data []byte) error {
	if len(data) > maxReplicatedBindingJSONBytes {
		return errors.New("vibedb: replicated shard store binding exceeds its byte bound")
	}
	var decoded replicatedBindingVibe
	if err := vibejson.Unmarshal(data, &decoded); err != nil {
		return err
	}
	*b = ReplicatedShardStoreBinding(decoded)
	return nil
}

func (l *ReplicatedShardStoreLimits) UnmarshalJSON(data []byte) error {
	if len(data) > maxReplicatedLimitsJSONBytes {
		return errors.New("vibedb: replicated shard store limits exceed their byte bound")
	}
	var decoded replicatedLimitsVibe
	if err := vibejson.Unmarshal(data, &decoded); err != nil {
		return err
	}
	*l = ReplicatedShardStoreLimits(decoded)
	return nil
}

func (r *ReplicatedShardRelationIdentity) UnmarshalJSON(data []byte) error {
	return decodeBoundedReplicatedRelation(data, r)
}

func (i *ReplicatedShardStoreIdentity) UnmarshalJSON(data []byte) error {
	if len(data) > maxReplicatedStoreJSONBytes {
		return errors.New("vibedb: replicated shard store identity exceeds its byte bound")
	}
	var decoded replicatedStoreIdentityVibe
	if err := vibejson.Unmarshal(data, &decoded); err != nil {
		return err
	}
	*i = decoded.identity
	return nil
}

func (a *replicatedAuthorityVibe) MarshalVibeJSON(w vibejson.TrustedAppender) vibejson.TrustedAppender {
	return replstore.AppendAuthority(w, toRSAuthority(ReplicatedAuthorityProfile(*a)))
}

func (b *replicatedBindingVibe) MarshalVibeJSON(w vibejson.TrustedAppender) vibejson.TrustedAppender {
	return replstore.AppendBinding(w, toRSBinding(ReplicatedShardStoreBinding(*b)))
}

func (l *replicatedLimitsVibe) MarshalVibeJSON(w vibejson.TrustedAppender) vibejson.TrustedAppender {
	return replstore.AppendLimits(w, toRSLimits(ReplicatedShardStoreLimits(*l)))
}

func (r *replicatedRelationVibe) MarshalVibeJSON(w vibejson.TrustedAppender) vibejson.TrustedAppender {
	return replstore.AppendRelation(w, toRSRelation(ReplicatedShardRelationIdentity(*r)))
}

func (i *replicatedStoreIdentityVibe) MarshalVibeJSON(w vibejson.TrustedAppender) vibejson.TrustedAppender {
	id := toRSIdentity(i.identity)
	return replstore.AppendStoreIdentity(w, &id)
}

func (a *replicatedAuthorityVibe) UnmarshalVibeJSON(c vibejson.DecodeCursor) (vibejson.DecodeCursor, error) {
	var decoded replstore.AuthorityProfile
	if err := replstore.DecodeAuthorityVibe(replstoreValidationHost(), &c, &decoded); err != nil {
		return c, err
	}
	*a = replicatedAuthorityVibe(fromRSAuthority(decoded))
	return c, nil
}

func (b *replicatedBindingVibe) UnmarshalVibeJSON(c vibejson.DecodeCursor) (vibejson.DecodeCursor, error) {
	var decoded replstore.StoreBinding
	if err := replstore.DecodeBindingVibe(replstoreValidationHost(), &c, &decoded); err != nil {
		return c, err
	}
	*b = replicatedBindingVibe(fromRSBinding(decoded))
	return c, nil
}

func (l *replicatedLimitsVibe) UnmarshalVibeJSON(c vibejson.DecodeCursor) (vibejson.DecodeCursor, error) {
	var decoded replstore.StoreLimits
	if err := replstore.DecodeLimitsVibe(replstoreValidationHost(), &c, &decoded); err != nil {
		return c, err
	}
	*l = replicatedLimitsVibe(fromRSLimits(decoded))
	return c, nil
}

func (r *replicatedRelationVibe) UnmarshalVibeJSON(c vibejson.DecodeCursor) (vibejson.DecodeCursor, error) {
	var decoded replstore.RelationIdentity
	if err := replstore.DecodeRelationVibe(replstoreValidationHost(), &c, &decoded); err != nil {
		return c, err
	}
	*r = replicatedRelationVibe(fromRSRelation(decoded))
	return c, nil
}

func (i *replicatedStoreIdentityVibe) UnmarshalVibeJSON(c vibejson.DecodeCursor) (vibejson.DecodeCursor, error) {
	var decoded replstore.StoreIdentity
	if err := replstore.DecodeStoreIdentityVibe(replstoreValidationHost(), &c, &decoded); err != nil {
		return c, err
	}
	i.identity = fromRSIdentity(decoded)
	return c, nil
}

func decodeReplicatedStoreIdentityVibe(c *vibejson.DecodeCursor, dst *ReplicatedShardStoreIdentity) error {
	var decoded replstore.StoreIdentity
	if err := replstore.DecodeStoreIdentityVibe(replstoreValidationHost(), c, &decoded); err != nil {
		return err
	}
	*dst = fromRSIdentity(decoded)
	return nil
}

func decodeBoundedReplicatedRelation(data []byte, dst *ReplicatedShardRelationIdentity) error {
	if len(data) > maxReplicatedRelationJSONBytes {
		return errors.New("vibedb: replicated shard relation exceeds its byte bound")
	}
	var decoded replicatedRelationVibe
	if err := vibejson.Unmarshal(data, &decoded); err != nil {
		return err
	}
	*dst = ReplicatedShardRelationIdentity(decoded)
	return nil
}

func decodeReplicatedShardSidecarsVibe(c *vibejson.DecodeCursor, dst *ReplicatedShardStoreSidecarProfile) error {
	var decoded replicatedShardStoreSidecarVibe
	next, err := decoded.UnmarshalVibeJSON(*c)
	*c = next
	if err != nil {
		return err
	}
	*dst = ReplicatedShardStoreSidecarProfile(decoded)
	return nil
}

func requireReplicatedFields(seen uint64, names []string, kind string) error {
	return replstore.RequireFields(seen, names, kind)
}
