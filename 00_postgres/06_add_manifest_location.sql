-- Locally maintained extra manifest locations per provider, probed before the
-- DEQAR-derived ones (SCHAC code, website). Kept separate from provider.metadata
-- so that a DEQAR refresh never overwrites them. A location is either a bare
-- domain (probed via DNS TXT + .well-known) or a full http(s):// manifest URL.
CREATE TABLE IF NOT EXISTS provider_manifest_location (
    location_uuid UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    provider_uuid UUID NOT NULL,
    location VARCHAR NOT NULL,
    note VARCHAR,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    FOREIGN KEY (provider_uuid) REFERENCES provider(provider_uuid) ON DELETE CASCADE,
    UNIQUE (provider_uuid, location)
);
