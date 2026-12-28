TRUNCATE delivery_exit.route_plan, delivery_exit.receipts, delivery_exit.effects;
INSERT INTO delivery_exit.route_plan SELECT id, route, stops FROM delivery_stage.plans;
INSERT INTO delivery_exit.receipts SELECT * FROM delivery_stage.receipts;
INSERT INTO delivery_exit.effects
    SELECT DISTINCT ON (id) id, command_id, version
    FROM delivery_stage.receipts ORDER BY id DESC, version DESC;
