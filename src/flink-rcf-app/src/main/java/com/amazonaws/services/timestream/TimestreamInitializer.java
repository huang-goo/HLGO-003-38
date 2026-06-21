/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.timestream;

import com.amazonaws.ClientConfiguration;
import com.amazonaws.services.timestreamwrite.AmazonTimestreamWrite;
import com.amazonaws.services.timestreamwrite.AmazonTimestreamWriteClientBuilder;
import com.amazonaws.services.timestreamwrite.model.*;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

public class TimestreamInitializer {

	public enum CompatibilityStrategy {
		FAIL_FAST,
		AUTO_UPDATE_SAFE,
		AUTO_UPDATE_ALL,
		LOG_ONLY
	}

	public enum ChangeType {
		NO_CHANGE,
		RETENTION_EXTENDED,
		RETENTION_REDUCED,
		NEW_DATABASE,
		NEW_TABLE,
		CONFLICT
	}

	public enum ConflictSeverity {
		INFO,
		WARNING,
		ERROR,
		CRITICAL
	}

	public static class SchemaDiff {
		private final ChangeType changeType;
		private final ConflictSeverity severity;
		private final String fieldName;
		private final Object expectedValue;
		private final Object actualValue;
		private final String description;
		private final boolean autoFixable;

		public SchemaDiff(ChangeType changeType, ConflictSeverity severity, String fieldName,
						  Object expectedValue, Object actualValue, String description, boolean autoFixable) {
			this.changeType = changeType;
			this.severity = severity;
			this.fieldName = fieldName;
			this.expectedValue = expectedValue;
			this.actualValue = actualValue;
			this.description = description;
			this.autoFixable = autoFixable;
		}

		public ChangeType getChangeType() { return changeType; }
		public ConflictSeverity getSeverity() { return severity; }
		public String getFieldName() { return fieldName; }
		public Object getExpectedValue() { return expectedValue; }
		public Object getActualValue() { return actualValue; }
		public String getDescription() { return description; }
		public boolean isAutoFixable() { return autoFixable; }

		@Override
		public String toString() {
			return String.format("[%s] %s: expected=%s, actual=%s - %s",
					severity, fieldName, expectedValue, actualValue, description);
		}
	}

	public static class InitializationResult {
		private final boolean success;
		private final String resourceName;
		private final List<SchemaDiff> diffs;
		private final List<String> repairActions;
		private final String errorMessage;

		public InitializationResult(boolean success, String resourceName, List<SchemaDiff> diffs,
									List<String> repairActions, String errorMessage) {
			this.success = success;
			this.resourceName = resourceName;
			this.diffs = diffs;
			this.repairActions = repairActions;
			this.errorMessage = errorMessage;
		}

		public boolean isSuccess() { return success; }
		public String getResourceName() { return resourceName; }
		public List<SchemaDiff> getDiffs() { return diffs; }
		public List<String> getRepairActions() { return repairActions; }
		public String getErrorMessage() { return errorMessage; }

		public boolean hasChanges() {
			return diffs != null && !diffs.isEmpty() &&
					diffs.stream().anyMatch(d -> d.getChangeType() != ChangeType.NO_CHANGE);
		}

		public boolean hasConflicts() {
			return diffs != null && diffs.stream().anyMatch(d -> d.getChangeType() == ChangeType.CONFLICT);
		}
	}

	private static final long HT_TTL_HOURS = 24L;
	private static final long CT_TTL_DAYS = 7L;
	private static final int MAX_RETRIES = 5;
	private static final long BASE_RETRY_DELAY_MS = 500;

	private final AmazonTimestreamWrite writeClient;
	private final CompatibilityStrategy strategy;
	private final long expectedMemoryTtlHours;
	private final long expectedMagneticTtlDays;

	public TimestreamInitializer(String region) {
		this(region, CompatibilityStrategy.AUTO_UPDATE_SAFE, HT_TTL_HOURS, CT_TTL_DAYS);
	}

	public TimestreamInitializer(String region, CompatibilityStrategy strategy) {
		this(region, strategy, HT_TTL_HOURS, CT_TTL_DAYS);
	}

	public TimestreamInitializer(String region, CompatibilityStrategy strategy,
								 long expectedMemoryTtlHours, long expectedMagneticTtlDays) {
		final ClientConfiguration clientConfiguration = new ClientConfiguration().withMaxConnections(5000)
				.withRequestTimeout(20 * 1000).withMaxErrorRetry(10);

		this.writeClient = AmazonTimestreamWriteClientBuilder.standard().withRegion(region)
				.withClientConfiguration(clientConfiguration).build();
		this.strategy = strategy;
		this.expectedMemoryTtlHours = expectedMemoryTtlHours;
		this.expectedMagneticTtlDays = expectedMagneticTtlDays;
	}

	public InitializationResult createDatabase(String databaseName) {
		return executeWithRetry(() -> initializeDatabase(databaseName), "createDatabase");
	}

	public InitializationResult createTable(String databaseName, String tableName) {
		return executeWithRetry(() -> initializeTable(databaseName, tableName), "createTable");
	}

	private InitializationResult initializeDatabase(String databaseName) {
		List<SchemaDiff> diffs = new ArrayList<>();
		List<String> repairActions = new ArrayList<>();

		Database existingDb = describeDatabaseSafe(databaseName);

		if (existingDb == null) {
			try {
				CreateDatabaseRequest request = new CreateDatabaseRequest();
				request.setDatabaseName(databaseName);
				writeClient.createDatabase(request);
				System.out.println("Database [" + databaseName + "] created successfully");
				diffs.add(new SchemaDiff(ChangeType.NEW_DATABASE, ConflictSeverity.INFO,
						"database", null, databaseName, "New database created", true));
				return new InitializationResult(true, databaseName, diffs, repairActions, null);
			} catch (ConflictException e) {
				System.out.println("Database [" + databaseName + "] exists (concurrent creation). Verifying...");
				existingDb = describeDatabaseSafe(databaseName);
				if (existingDb == null) {
					return buildFailureResult(databaseName, diffs, repairActions,
							"Database creation conflict but unable to verify existence", e);
				}
			} catch (Exception e) {
				return buildFailureResult(databaseName, diffs, repairActions,
						"Failed to create database", e);
			}
		}

		System.out.println("Database [" + databaseName + "] exists. Checking schema...");
		diffs.add(new SchemaDiff(ChangeType.NO_CHANGE, ConflictSeverity.INFO,
				"database", databaseName, databaseName, "Database exists", true));

		return new InitializationResult(true, databaseName, diffs, repairActions, null);
	}

	private InitializationResult initializeTable(String databaseName, String tableName) {
		List<SchemaDiff> diffs = new ArrayList<>();
		List<String> repairActions = new ArrayList<>();

		Table existingTable = describeTableSafe(databaseName, tableName);

		if (existingTable == null) {
			try {
				CreateTableRequest createTableRequest = new CreateTableRequest();
				createTableRequest.setDatabaseName(databaseName);
				createTableRequest.setTableName(tableName);
				RetentionProperties retentionProperties = buildExpectedRetentionProperties();
				createTableRequest.setRetentionProperties(retentionProperties);
				writeClient.createTable(createTableRequest);
				System.out.println("Table [" + tableName + "] successfully created.");
				diffs.add(new SchemaDiff(ChangeType.NEW_TABLE, ConflictSeverity.INFO,
						"table", null, tableName, "New table created with expected retention", true));
				return new InitializationResult(true, databaseName + "." + tableName, diffs, repairActions, null);
			} catch (ConflictException e) {
				System.out.println("Table [" + tableName + "] exists (concurrent creation). Verifying...");
				existingTable = describeTableSafe(databaseName, tableName);
				if (existingTable == null) {
					return buildFailureResult(databaseName + "." + tableName, diffs, repairActions,
							"Table creation conflict but unable to verify existence", e);
				}
			} catch (Exception e) {
				return buildFailureResult(databaseName + "." + tableName, diffs, repairActions,
						"Failed to create table", e);
			}
		}

		System.out.println("Table [" + tableName + "] exists. Checking schema...");
		List<SchemaDiff> schemaDiffs = compareRetentionProperties(
				existingTable.getRetentionProperties(), buildExpectedRetentionProperties());
		diffs.addAll(schemaDiffs);

		for (SchemaDiff diff : diffs) {
			System.out.println("Schema diff detected: " + diff);
		}

		if (!schemaDiffs.isEmpty()) {
			InitializationResult resolutionResult = resolveSchemaConflicts(
					databaseName, tableName, schemaDiffs, repairActions);
			if (!resolutionResult.isSuccess()) {
				return resolutionResult;
			}
			diffs = resolutionResult.getDiffs();
		}

		generateRepairActions(databaseName, tableName, diffs, repairActions);

		if (hasBlockingConflicts(diffs)) {
			String errorMsg = "Schema conflicts detected that require manual intervention";
			System.err.println("ERROR: " + errorMsg);
			for (String action : repairActions) {
				System.err.println("  Repair: " + action);
			}
			return new InitializationResult(false, databaseName + "." + tableName, diffs, repairActions, errorMsg);
		}

		return new InitializationResult(true, databaseName + "." + tableName, diffs, repairActions, null);
	}

	private List<SchemaDiff> compareRetentionProperties(RetentionProperties actual, RetentionProperties expected) {
		List<SchemaDiff> diffs = new ArrayList<>();

		if (actual == null) {
			diffs.add(new SchemaDiff(ChangeType.CONFLICT, ConflictSeverity.ERROR,
					"retentionProperties", expected, null,
					"Existing table has no retention properties configured", false));
			return diffs;
		}

		Long actualMemoryTtl = actual.getMemoryStoreRetentionPeriodInHours();
		Long expectedMemoryTtl = expected.getMemoryStoreRetentionPeriodInHours();

		if (actualMemoryTtl == null) {
			diffs.add(new SchemaDiff(ChangeType.CONFLICT, ConflictSeverity.ERROR,
					"memoryStoreRetentionPeriodInHours", expectedMemoryTtl, null,
					"Memory store TTL is not configured", true));
		} else if (!actualMemoryTtl.equals(expectedMemoryTtl)) {
			ChangeType changeType = actualMemoryTtl < expectedMemoryTtl ?
					ChangeType.RETENTION_EXTENDED : ChangeType.RETENTION_REDUCED;
			ConflictSeverity severity = actualMemoryTtl < expectedMemoryTtl ?
					ConflictSeverity.WARNING : ConflictSeverity.ERROR;
			boolean autoFixable = actualMemoryTtl < expectedMemoryTtl;

			diffs.add(new SchemaDiff(changeType, severity,
					"memoryStoreRetentionPeriodInHours", expectedMemoryTtl, actualMemoryTtl,
					String.format("Memory store TTL %s from %d to %d hours",
							changeType == ChangeType.RETENTION_EXTENDED ? "extended" : "reduced",
							actualMemoryTtl, expectedMemoryTtl), autoFixable));
		} else {
			diffs.add(new SchemaDiff(ChangeType.NO_CHANGE, ConflictSeverity.INFO,
					"memoryStoreRetentionPeriodInHours", expectedMemoryTtl, actualMemoryTtl,
					"Memory store TTL matches expected configuration", true));
		}

		Long actualMagneticTtl = actual.getMagneticStoreRetentionPeriodInDays();
		Long expectedMagneticTtl = expected.getMagneticStoreRetentionPeriodInDays();

		if (actualMagneticTtl == null) {
			diffs.add(new SchemaDiff(ChangeType.CONFLICT, ConflictSeverity.ERROR,
					"magneticStoreRetentionPeriodInDays", expectedMagneticTtl, null,
					"Magnetic store TTL is not configured", true));
		} else if (!actualMagneticTtl.equals(expectedMagneticTtl)) {
			ChangeType changeType = actualMagneticTtl < expectedMagneticTtl ?
					ChangeType.RETENTION_EXTENDED : ChangeType.RETENTION_REDUCED;
			ConflictSeverity severity = actualMagneticTtl < expectedMagneticTtl ?
					ConflictSeverity.WARNING : ConflictSeverity.ERROR;
			boolean autoFixable = actualMagneticTtl < expectedMagneticTtl;

			diffs.add(new SchemaDiff(changeType, severity,
					"magneticStoreRetentionPeriodInDays", expectedMagneticTtl, actualMagneticTtl,
					String.format("Magnetic store TTL %s from %d to %d days",
							changeType == ChangeType.RETENTION_EXTENDED ? "extended" : "reduced",
							actualMagneticTtl, expectedMagneticTtl), autoFixable));
		} else {
			diffs.add(new SchemaDiff(ChangeType.NO_CHANGE, ConflictSeverity.INFO,
					"magneticStoreRetentionPeriodInDays", expectedMagneticTtl, actualMagneticTtl,
					"Magnetic store TTL matches expected configuration", true));
		}

		return diffs;
	}

	private InitializationResult resolveSchemaConflicts(String databaseName, String tableName,
														List<SchemaDiff> diffs, List<String> repairActions) {
		boolean hasUnfixable = diffs.stream().anyMatch(d -> !d.isAutoFixable());
		boolean hasSafeChanges = diffs.stream().anyMatch(d ->
				d.isAutoFixable() && d.getChangeType() != ChangeType.NO_CHANGE);
		boolean hasUnsafeChanges = diffs.stream().anyMatch(d ->
				d.getChangeType() == ChangeType.RETENTION_REDUCED);

		switch (strategy) {
			case FAIL_FAST:
				if (hasSafeChanges || hasUnsafeChanges) {
					String msg = "Schema changes detected in FAIL_FAST mode. " +
							"Please review and update configuration or change strategy.";
					System.err.println("ERROR: " + msg);
					return new InitializationResult(false, databaseName + "." + tableName,
							diffs, repairActions, msg);
				}
				break;

			case AUTO_UPDATE_SAFE:
				if (hasUnsafeChanges) {
					String msg = "Unsafe schema changes (retention reduction) detected. " +
							"Manual intervention required.";
					System.err.println("ERROR: " + msg);
					return new InitializationResult(false, databaseName + "." + tableName,
							diffs, repairActions, msg);
				}
				if (hasSafeChanges) {
					return autoUpdateTable(databaseName, tableName, diffs, repairActions);
				}
				break;

			case AUTO_UPDATE_ALL:
				if (hasSafeChanges || hasUnsafeChanges) {
					if (hasUnsafeChanges) {
						System.err.println("WARNING: Applying unsafe schema changes (retention reduction) " +
								"due to AUTO_UPDATE_ALL strategy. Data may be lost!");
					}
					return autoUpdateTable(databaseName, tableName, diffs, repairActions);
				}
				break;

			case LOG_ONLY:
				System.out.println("LOG_ONLY strategy: Schema changes detected but not applied.");
				break;
		}

		return new InitializationResult(true, databaseName + "." + tableName, diffs, repairActions, null);
	}

	private InitializationResult autoUpdateTable(String databaseName, String tableName,
												 List<SchemaDiff> diffs, List<String> repairActions) {
		try {
			UpdateTableRequest updateRequest = new UpdateTableRequest();
			updateRequest.setDatabaseName(databaseName);
			updateRequest.setTableName(tableName);
			updateRequest.setRetentionProperties(buildExpectedRetentionProperties());

			writeClient.updateTable(updateRequest);
			System.out.println("Table [" + tableName + "] updated successfully with new retention properties.");

			List<SchemaDiff> updatedDiffs = new ArrayList<>();
			for (SchemaDiff diff : diffs) {
				if (diff.getChangeType() != ChangeType.NO_CHANGE) {
					updatedDiffs.add(new SchemaDiff(ChangeType.NO_CHANGE, ConflictSeverity.INFO,
							diff.getFieldName(), diff.getExpectedValue(), diff.getExpectedValue(),
							"Auto-updated: " + diff.getDescription(), true));
				} else {
					updatedDiffs.add(diff);
				}
			}
			return new InitializationResult(true, databaseName + "." + tableName,
					updatedDiffs, repairActions, null);
		} catch (ConflictException e) {
			System.out.println("Table update conflict (concurrent update). Re-verifying...");
			Table updatedTable = describeTableSafe(databaseName, tableName);
			if (updatedTable != null) {
				List<SchemaDiff> recheckDiffs = compareRetentionProperties(
						updatedTable.getRetentionProperties(), buildExpectedRetentionProperties());
				if (recheckDiffs.stream().allMatch(d -> d.getChangeType() == ChangeType.NO_CHANGE)) {
					System.out.println("Table already updated by concurrent process.");
					return new InitializationResult(true, databaseName + "." + tableName,
							recheckDiffs, repairActions, null);
				}
			}
			return buildFailureResult(databaseName + "." + tableName, diffs, repairActions,
					"Failed to update table due to conflict", e);
		} catch (Exception e) {
			return buildFailureResult(databaseName + "." + tableName, diffs, repairActions,
					"Failed to update table", e);
		}
	}

	private void generateRepairActions(String databaseName, String tableName,
									   List<SchemaDiff> diffs, List<String> repairActions) {
		String tableArn = String.format("arn:aws:timestream:*:*:database/%s/table/%s",
				databaseName, tableName);

		for (SchemaDiff diff : diffs) {
			if (diff.getChangeType() == ChangeType.NO_CHANGE) {
				continue;
			}

			if (diff.isAutoFixable()) {
				repairActions.add(String.format(
						"[AUTO-FIXABLE] AWS CLI: aws timestream-write update-table " +
								"--database-name %s --table-name %s " +
								"--retention-properties " +
								"MemoryStoreRetentionPeriodInHours=%d,MagneticStoreRetentionPeriodInDays=%d",
						databaseName, tableName, expectedMemoryTtlHours, expectedMagneticTtlDays));
			} else {
				if (diff.getChangeType() == ChangeType.RETENTION_REDUCED) {
					repairActions.add(String.format(
							"[MANUAL] Reduce retention period (DATA LOSS RISK!) for %s: " +
									"aws timestream-write update-table --database-name %s --table-name %s " +
									"--retention-properties " +
									"MemoryStoreRetentionPeriodInHours=%d,MagneticStoreRetentionPeriodInDays=%d",
							tableArn, databaseName, tableName,
							expectedMemoryTtlHours, expectedMagneticTtlDays));
					repairActions.add(String.format(
							"[ALTERNATIVE] Update application configuration to match existing retention: " +
									"memoryTtl=%dh, magneticTtl=%dd",
							diff.getActualValue(), expectedMagneticTtlDays));
				} else {
					repairActions.add(String.format(
							"[MANUAL] Fix %s for table %s: Expected %s, got %s",
							diff.getFieldName(), tableArn, diff.getExpectedValue(), diff.getActualValue()));
				}
			}
		}

		repairActions.add(String.format(
				"[VERIFY] Check current table configuration: " +
						"aws timestream-write describe-table --database-name %s --table-name %s",
				databaseName, tableName));
		repairActions.add(String.format(
				"[DEBUG] Enable detailed logging with system property: " +
						"-Dcom.amazonaws.services.timestream.TimestreamInitializer.debug=true"));
	}

	private Database describeDatabaseSafe(String databaseName) {
		try {
			DescribeDatabaseRequest request = new DescribeDatabaseRequest();
			request.setDatabaseName(databaseName);
			DescribeDatabaseResult result = writeClient.describeDatabase(request);
			return result.getDatabase();
		} catch (ResourceNotFoundException e) {
			return null;
		} catch (Exception e) {
			System.err.println("Warning: Failed to describe database [" + databaseName + "]: " + e.getMessage());
			return null;
		}
	}

	private Table describeTableSafe(String databaseName, String tableName) {
		try {
			DescribeTableRequest request = new DescribeTableRequest();
			request.setDatabaseName(databaseName);
			request.setTableName(tableName);
			DescribeTableResult result = writeClient.describeTable(request);
			return result.getTable();
		} catch (ResourceNotFoundException e) {
			return null;
		} catch (Exception e) {
			System.err.println("Warning: Failed to describe table [" + databaseName + "." +
					tableName + "]: " + e.getMessage());
			return null;
		}
	}

	private RetentionProperties buildExpectedRetentionProperties() {
		return new RetentionProperties()
				.withMemoryStoreRetentionPeriodInHours(expectedMemoryTtlHours)
				.withMagneticStoreRetentionPeriodInDays(expectedMagneticTtlDays);
	}

	private boolean hasBlockingConflicts(List<SchemaDiff> diffs) {
		return diffs.stream().anyMatch(d ->
				d.getSeverity() == ConflictSeverity.CRITICAL ||
				d.getSeverity() == ConflictSeverity.ERROR);
	}

	private InitializationResult buildFailureResult(String resourceName, List<SchemaDiff> diffs,
													List<String> repairActions, String message, Exception e) {
		String fullMessage = message + ": " + e.getMessage();
		System.err.println("ERROR: " + fullMessage);

		repairActions.add("[RETRY] Re-run the application - transient errors may resolve automatically");
		repairActions.add("[CHECK] Verify AWS credentials and Timestream service availability");
		repairActions.add("[CHECK] Ensure IAM permissions include timestream:CreateDatabase, " +
				"timestream:CreateTable, timestream:DescribeDatabase, timestream:DescribeTable, " +
				"timestream:UpdateTable");

		return new InitializationResult(false, resourceName, diffs, repairActions, fullMessage);
	}

	private <T> T executeWithRetry(java.util.function.Supplier<T> action, String operationName) {
		int attempt = 0;
		Exception lastException = null;

		while (attempt < MAX_RETRIES) {
			try {
				return action.get();
			} catch (ConflictException e) {
				throw e;
			} catch (Exception e) {
				lastException = e;
				attempt++;
				if (attempt >= MAX_RETRIES) {
					break;
				}
				long delay = BASE_RETRY_DELAY_MS * (1L << (attempt - 1));
				System.out.printf("Attempt %d/%d for %s failed. Retrying in %dms...%n",
						attempt, MAX_RETRIES, operationName, delay);
				try {
					TimeUnit.MILLISECONDS.sleep(delay);
				} catch (InterruptedException ie) {
					Thread.currentThread().interrupt();
					break;
				}
			}
		}

		throw new RuntimeException(String.format("Operation %s failed after %d attempts",
				operationName, MAX_RETRIES), lastException);
	}

	public void shutdown() {
		if (writeClient != null) {
			writeClient.shutdown();
		}
	}
}
