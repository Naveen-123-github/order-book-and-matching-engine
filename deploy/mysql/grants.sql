-- Runs once when the MySQL volume is first created. PROCESS lets the app read InnoDB lock/deadlock diagnostics.
GRANT PROCESS ON *.* TO 'exchange'@'%';
