SELECT s.command_id,s.id,s.version FROM delivery_stage.receipts s
                    WHERE (s.id,s.version)>($1,$2) AND NOT EXISTS (SELECT FROM delivery_bridge.receipts b
                        WHERE b.command_id=s.command_id)
                    ORDER BY s.id,s.version LIMIT 64
