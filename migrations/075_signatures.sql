-- signatures (model 31): specialist members that abstain unless a rare pattern shows in the
-- Tempest data, and state confidence from their own matches and spread. first signature:
-- night rebound (temperature climbing off the overnight low), split by 3h pressure change into
-- advection (1) and mixing (2). type 'base' so a firing member feeds the ensemble through its
-- tune weight and confidence like any other model.

insert or ignore into models (id, name, type) values (31, 'signatures', 'base');

insert or ignore into members (model_id, member_id, name) values (31, 0, null);
insert or ignore into members (model_id, member_id, name) values (31, 1, 'night_rebound_adv');
insert or ignore into members (model_id, member_id, name) values (31, 2, 'night_rebound_mix');
