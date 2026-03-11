DROP TABLE oscar_all_jobs;

CREATE TABLE oscar_all_jobs AS
SELECT DISTINCT
	ass.user,
	ass.parent_acct,
	job.id_user,
	job.account,
	job.id_qos,
	qos.name AS qos_name,
	acc.organization,
	job.partition,
	job.id_group,
	job.job_name,
	job.cpus_req,
	job.mem_req,
	job.nodes_alloc,
	job.nodelist,
	job.tres_alloc,
	job.gres_used,
	CASE
		WHEN job.tres_alloc LIKE '%1001=%' THEN SUBSTR(job.tres_alloc, LOCATE('1001=', job.tres_alloc) + 5)
		ELSE 0
	END AS gpus_req,
	job.time_start,
	job.time_end,
	FROM_UNIXTIME(job.time_submit) AS submit_time,
	FROM_UNIXTIME(job.time_start) AS start_time,
	FROM_UNIXTIME(job.time_end) AS end_time,
	job.timelimit,
	TIMESTAMPDIFF(SECOND, FROM_UNIXTIME(job.time_submit), FROM_UNIXTIME(job.time_start)) AS sec_waiting_in_queue,
	-- TIMEDIFF(FROM_UNIXTIME(job.time_end), FROM_UNIXTIME(job.time_start)) AS total_runtime,
	TIMESTAMPDIFF(SECOND, FROM_UNIXTIME(job.time_start), FROM_UNIXTIME(job.time_end)) AS sec_runtime,
	TIMESTAMPDIFF(MINUTE, FROM_UNIXTIME(job.time_start), FROM_UNIXTIME(job.time_end)) AS min_runtime,
	TIMESTAMPDIFF(HOUR, FROM_UNIXTIME(job.time_start), FROM_UNIXTIME(job.time_end)) AS hour_runtime,
	TIMESTAMPDIFF(DAY, FROM_UNIXTIME(job.time_start), FROM_UNIXTIME(job.time_end)) AS day_runtime,
	job.exit_code,
	jst.batch_script,
	job.admin_comment
FROM
	slurmctld_job_table job
	LEFT JOIN slurmctld_assoc_table ass ON job.id_assoc = ass.id_assoc
	LEFT JOIN qos_table qos ON job.id_qos = qos.id
	LEFT JOIN acct_table acc ON job.account = acc.name
	LEFT JOIN slurmctld_job_script_table jst ON job.script_hash_inx = jst.hash_inx
WHERE
	time_start > 0
	AND time_end != 0
	AND nodes_alloc > 0
ORDER BY
	FROM_UNIXTIME(job.time_start) DESC;



SELECT *
INTO OUTFILE '/tmp/oscar_all_jobs.csv'
FIELDS TERMINATED BY ','
OPTIONALLY ENCLOSED BY '"'
LINES TERMINATED BY '\n'
FROM oscar_all_jobs;
