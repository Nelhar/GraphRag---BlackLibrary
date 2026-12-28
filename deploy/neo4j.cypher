// Bootstrap for an empty I22 graph (EMBED_DIM=1024).
CREATE CONSTRAINT source_id IF NOT EXISTS FOR (n:Source) REQUIRE n.id IS UNIQUE;
CREATE CONSTRAINT chunk_id  IF NOT EXISTS FOR (n:Chunk)  REQUIRE n.id IS UNIQUE;
CREATE CONSTRAINT entity_id IF NOT EXISTS FOR (n:Entity) REQUIRE n.id IS UNIQUE;
CREATE CONSTRAINT claim_id  IF NOT EXISTS FOR (n:Claim)  REQUIRE n.id IS UNIQUE;

CREATE INDEX entity_kind    IF NOT EXISTS FOR (n:Entity) ON (n.pack, n.kind);
CREATE INDEX entity_name    IF NOT EXISTS FOR (n:Entity) ON (n.name);
CREATE INDEX claim_created  IF NOT EXISTS FOR (n:Claim)  ON (n.created_at);

CREATE INDEX source_created_by IF NOT EXISTS FOR (n:Source) ON (n.created_by);
CREATE INDEX chunk_created_by  IF NOT EXISTS FOR (n:Chunk)  ON (n.created_by);
CREATE INDEX entity_created_by IF NOT EXISTS FOR (n:Entity) ON (n.created_by);
CREATE INDEX claim_created_by  IF NOT EXISTS FOR (n:Claim)  ON (n.created_by);

CREATE VECTOR INDEX entity_vec IF NOT EXISTS
FOR (n:Entity) ON (n.embedding)
OPTIONS {indexConfig: {`vector.dimensions`: 1024, `vector.similarity_function`: 'cosine'}};

CREATE VECTOR INDEX claim_vec IF NOT EXISTS
FOR (n:Claim) ON (n.embedding)
OPTIONS {indexConfig: {`vector.dimensions`: 1024, `vector.similarity_function`: 'cosine'}};