-- One row per DelegateVotesChanged: the votes a delegate held from `from_block` until `to_block`.
-- Votes at block B: from_block <= B AND (to_block IS NULL OR to_block > B). Several changes in one
-- block give empty ranges for all but the last, which is what getPriorVotes reports.
CREATE VIEW delegate_vote_ranges AS
  SELECT delegate, "newBalance_dec" AS votes, block_number AS from_block,
         lead(block_number) OVER (PARTITION BY delegate ORDER BY block_number, log_index) AS to_block
  FROM nouns_token__delegate_votes_changed;
