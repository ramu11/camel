/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.camel.component.aws2.s3.integration;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import org.apache.camel.EndpointInject;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.component.aws2.s3.AWS2S3Component;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.S3Object;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Regression tests for CAMEL-29123.
 *
 * <p>
 * These tests use the module's real AWS test service and real S3 client. Each pair of direct routes has a separate
 * Camel send step, and both send steps use the exact same endpoint URI. Camel therefore creates separate producers for
 * one shared endpoint, which is the lifecycle combination reported by the issue. No Mockito or mocked S3 client is used
 * here.
 * </p>
 */
public class S3StreamUploadMultipleProducersIT extends Aws2S3Base {

    private String progressiveBucket;
    private String timestampBucket;
    private String unaffectedBucket;

    @EndpointInject
    private ProducerTemplate template;

    @Override
    protected RouteBuilder createRouteBuilder() {
        progressiveBucket = name.get() + "-camel29123-progressive";
        timestampBucket = name.get() + "-camel29123-grouped";
        unaffectedBucket = name.get() + "-camel29123-unaffected";

        String progressiveUri = "aws2-s3://" + progressiveBucket
                                + "?autoCreateBucket=true&streamingUploadMode=true&keyName=progressive.txt"
                                + "&batchMessageNumber=2&namingStrategy=progressive";
        String progressiveWithoutExtensionUri = "aws2-s3://" + progressiveBucket
                                                + "?autoCreateBucket=true&streamingUploadMode=true&keyName=progressive"
                                                + "&batchMessageNumber=1&namingStrategy=progressive";
        String differentEndpointUri = "aws2-s3://" + progressiveBucket
                                      + "?autoCreateBucket=true&streamingUploadMode=true&keyName=independent.txt"
                                      + "&batchMessageNumber=1&namingStrategy=progressive";

        String timestampGroupedUri = "aws2-s3://" + timestampBucket
                                     + "?autoCreateBucket=true&streamingUploadMode=true&keyName=grouped.txt"
                                     + "&batchMessageNumber=2&timestampGroupingEnabled=true"
                                     + "&timestampHeaderName=eventTimestamp&timestampWindowSizeMillis=60000";

        String randomUri = "aws2-s3://" + unaffectedBucket
                           + "?autoCreateBucket=true&streamingUploadMode=true&keyName=random.txt"
                           + "&batchMessageNumber=1&namingStrategy=random";
        String timestampUri = "aws2-s3://" + unaffectedBucket
                              + "?autoCreateBucket=true&streamingUploadMode=true&keyName=timestamp.txt"
                              + "&batchMessageNumber=1&namingStrategy=timestamp";

        return new RouteBuilder() {
            @Override
            public void configure() {
                // Two distinct route send steps, same endpoint URI: two producers, one endpoint.
                from("direct:camel29123:progressive:first").routeId("camel29123-progressive-first")
                        .to(progressiveUri);
                from("direct:camel29123:progressive:second").routeId("camel29123-progressive-second")
                        .to(progressiveUri);

                // Edge cases: no extension and a different endpoint (different keyName) in the same bucket.
                from("direct:camel29123:progressive:plain:first").routeId("camel29123-progressive-plain-first")
                        .to(progressiveWithoutExtensionUri);
                from("direct:camel29123:progressive:plain:second").routeId("camel29123-progressive-plain-second")
                        .to(progressiveWithoutExtensionUri);
                from("direct:camel29123:progressive:independent").routeId("camel29123-progressive-independent")
                        .to(differentEndpointUri);

                // Both producers keep an upload open for the same timestamp window before either is completed.
                from("direct:camel29123:grouped:first").routeId("camel29123-grouped-first")
                        .to(timestampGroupedUri);
                from("direct:camel29123:grouped:second").routeId("camel29123-grouped-second")
                        .to(timestampGroupedUri);

                // Naming strategies which are not affected by CAMEL-29123 remain unchanged.
                from("direct:camel29123:random:first").routeId("camel29123-random-first").to(randomUri);
                from("direct:camel29123:random:second").routeId("camel29123-random-second").to(randomUri);
                from("direct:camel29123:timestamp:first").routeId("camel29123-timestamp-first").to(timestampUri);
                from("direct:camel29123:timestamp:second").routeId("camel29123-timestamp-second").to(timestampUri);
            }
        };
    }

    @BeforeEach
    void removeObjectsFromEarlierRuns() {
        clearBucket(progressiveBucket);
        clearBucket(timestampBucket);
        clearBucket(unaffectedBucket);
    }

    @Test
    public void progressiveNamesAreUniqueAcrossProducersOfTheSameEndpoint() throws Exception {
        // Keep both uploads open before either one completes. The first exchange of
        // each producer reserves its name while the other producer still has an open upload.
        template.sendBody("direct:camel29123:progressive:first", "progressive-first-1\n");
        template.sendBody("direct:camel29123:progressive:second", "progressive-second-1\n");
        template.sendBody("direct:camel29123:progressive:first", "progressive-first-2\n");
        template.sendBody("direct:camel29123:progressive:second", "progressive-second-2\n");

        // The same endpoint URI must allocate progressive.txt and progressive-1.txt,
        // even though each route owns a different producer instance.
        assertEquals(Set.of("progressive.txt", "progressive-1.txt"), objectKeys(progressiveBucket));
        assertEquals("progressive-first-1\nprogressive-first-2\n",
                objectBody(progressiveBucket, "progressive.txt"));
        assertEquals("progressive-second-1\nprogressive-second-2\n",
                objectBody(progressiveBucket, "progressive-1.txt"));

        // The same rule applies when the key has no extension.
        template.sendBody("direct:camel29123:progressive:plain:first", "plain-first\n");
        template.sendBody("direct:camel29123:progressive:plain:second", "plain-second\n");
        assertTrue(objectKeys(progressiveBucket).containsAll(Set.of("progressive", "progressive-1")));

        // The allocator is endpoint-scoped, not component-scoped: another keyName has its own sequence.
        template.sendBody("direct:camel29123:progressive:independent", "independent\n");
        assertTrue(objectKeys(progressiveBucket).contains("independent.txt"));
    }

    @Test
    public void progressiveSequenceSurvivesAllProducersStoppingAndStartingAgain() throws Exception {
        // Route stop completes its own open upload. Stop both routes so the endpoint has no active
        // producers, then start them again: the same cached endpoint must continue its sequence.
        template.sendBody("direct:camel29123:progressive:first", "before-restart\n");
        context.getRouteController().stopRoute("camel29123-progressive-first");
        context.getRouteController().stopRoute("camel29123-progressive-second");

        assertEquals(Set.of("progressive.txt"), objectKeys(progressiveBucket));
        assertEquals("before-restart\n", objectBody(progressiveBucket, "progressive.txt"));

        context.getRouteController().startRoute("camel29123-progressive-first");
        context.getRouteController().startRoute("camel29123-progressive-second");
        template.sendBody("direct:camel29123:progressive:second", "after-restart\n");

        context.getRouteController().stopRoute("camel29123-progressive-first");
        context.getRouteController().stopRoute("camel29123-progressive-second");

        assertEquals(Set.of("progressive.txt", "progressive-1.txt"), objectKeys(progressiveBucket));
        assertEquals("before-restart\n", objectBody(progressiveBucket, "progressive.txt"));
        assertEquals("after-restart\n", objectBody(progressiveBucket, "progressive-1.txt"));
    }

    @Test
    public void timestampGroupingReservesTheKeyBeforeAnotherProducerCompletesItsUpload() throws Exception {
        long timestamp = 1_700_000_000_000L;

        // First messages open two multipart uploads for the same window, one per producer.
        template.sendBodyAndHeader("direct:camel29123:grouped:first", "first-producer-1\n", "eventTimestamp", timestamp);
        template.sendBodyAndHeader("direct:camel29123:grouped:second", "second-producer-1\n", "eventTimestamp", timestamp);

        // The second message completes both uploads. Without an endpoint-shared reservation,
        // both producers can have selected the unsuffixed key while the bucket was still empty.
        template.sendBodyAndHeader("direct:camel29123:grouped:first", "first-producer-2\n", "eventTimestamp", timestamp);
        template.sendBodyAndHeader("direct:camel29123:grouped:second", "second-producer-2\n", "eventTimestamp", timestamp);

        Set<String> keys = objectKeys(timestampBucket);
        assertEquals(2, keys.size(), "both producers must leave a distinct object in the same timestamp window");

        String suffixedKey = keys.stream().filter(key -> key.endsWith("-1.txt")).findFirst().orElse(null);
        assertNotNull(suffixedKey, "the second reservation of the window must use the -1 suffix");
        String firstKey = suffixedKey.substring(0, suffixedKey.length() - "-1.txt".length()) + ".txt";
        assertTrue(keys.contains(firstKey), "the first upload keeps the unsuffixed timestamp-window key");

        Set<String> bodies = keys.stream().map(key -> objectBody(timestampBucket, key)).collect(Collectors.toSet());
        assertEquals(Set.of("first-producer-1\nfirst-producer-2\n", "second-producer-1\nsecond-producer-2\n"), bodies,
                "each producer must keep its own timestamp-window buffer");
    }

    @Test
    public void completedTimestampWindowUploadReservesTheNextSharedSuffix() throws Exception {
        long timestamp = 1_700_000_060_000L;

        // Complete the first producer's upload before the second producer starts its upload.
        template.sendBodyAndHeader("direct:camel29123:grouped:first", "first-1\n", "eventTimestamp", timestamp);
        template.sendBodyAndHeader("direct:camel29123:grouped:first", "first-2\n", "eventTimestamp", timestamp);
        template.sendBodyAndHeader("direct:camel29123:grouped:second", "second-1\n", "eventTimestamp", timestamp);
        template.sendBodyAndHeader("direct:camel29123:grouped:second", "second-2\n", "eventTimestamp", timestamp);

        Set<String> keys = objectKeys(timestampBucket);
        assertEquals(2, keys.size(), "a later upload of the same window must not replace the completed object");
        assertEquals(1, keys.stream().filter(key -> key.endsWith("-1.txt")).count(),
                "the second completed upload must use the next shared suffix");
        Set<String> bodies = keys.stream().map(key -> objectBody(timestampBucket, key)).collect(Collectors.toSet());
        assertEquals(Set.of("first-1\nfirst-2\n", "second-1\nsecond-2\n"), bodies);
    }

    @Test
    public void randomAndTimestampNamingWithoutGroupingRemainUnaffected() throws Exception {
        template.sendBody("direct:camel29123:random:first", "random-first\n");
        template.sendBody("direct:camel29123:random:second", "random-second\n");

        Set<String> randomKeys = objectKeys(unaffectedBucket).stream()
                .filter(key -> key.startsWith("random-")).collect(Collectors.toSet());
        assertEquals(2, randomKeys.size(), "random naming must keep both producer uploads");

        template.sendBody("direct:camel29123:timestamp:first", "timestamp-first\n");
        Thread.sleep(25L);
        template.sendBody("direct:camel29123:timestamp:second", "timestamp-second\n");

        Set<String> timestampKeys = objectKeys(unaffectedBucket).stream()
                .filter(key -> key.startsWith("timestamp-")).collect(Collectors.toSet());
        assertEquals(2, timestampKeys.size(), "timestamp naming without grouping must keep both uploads");
    }

    private S3Client s3Client() {
        AWS2S3Component component = context.getComponent("aws2-s3", AWS2S3Component.class);
        return component.getConfiguration().getAmazonS3Client();
    }

    private Set<String> objectKeys(String bucket) {
        return s3Client().listObjectsV2Paginator(ListObjectsV2Request.builder().bucket(bucket).build()).stream()
                .flatMap(response -> response.contents().stream())
                .map(S3Object::key)
                .collect(Collectors.toSet());
    }

    private String objectBody(String bucket, String key) {
        GetObjectRequest request = GetObjectRequest.builder().bucket(bucket).key(key).build();
        try (ResponseInputStream<GetObjectResponse> response = s3Client().getObject(request)) {
            return new String(response.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new IllegalStateException("Cannot read S3 object " + bucket + "/" + key, e);
        }
    }

    private void clearBucket(String bucket) {
        List<S3Object> objects = s3Client()
                .listObjectsV2Paginator(ListObjectsV2Request.builder().bucket(bucket).build()).stream()
                .flatMap(response -> response.contents().stream())
                .toList();
        for (S3Object object : objects) {
            s3Client().deleteObject(DeleteObjectRequest.builder().bucket(bucket).key(object.key()).build());
        }
    }
}
