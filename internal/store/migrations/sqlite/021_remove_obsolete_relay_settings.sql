-- Retire relay profiles while retaining accounts, keys, messages and the directory selection.
DELETE FROM config_values WHERE name IN ('muninn_ice','turn_addr','turn_user','turn_pass');
