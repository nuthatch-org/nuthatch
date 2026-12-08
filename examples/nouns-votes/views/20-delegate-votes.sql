-- Latest votes per delegate, as of the newest indexed block.
CREATE VIEW delegate_votes AS
  SELECT delegate, votes, from_block AS changed_at_block
  FROM delegate_vote_ranges WHERE to_block IS NULL;
