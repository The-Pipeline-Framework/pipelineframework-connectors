package org.pipelineframework.connector.query.dynamodb.fixture;

/**
 * Provides a package-private record instance from a separate package to verify cross-package
 * reflective input binding in {@code DynamoDbQueryPlan}.
 */
public final class PackagePrivateInputFixture {
    private PackagePrivateInputFixture() {
    }

    record CrossPackageKey(String pk, String sk) {
    }

    public static Object create(String pk, String sk) {
        return new CrossPackageKey(pk, sk);
    }
}
