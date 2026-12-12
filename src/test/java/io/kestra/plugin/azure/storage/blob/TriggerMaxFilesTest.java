package io.kestra.plugin.azure.storage.blob;

import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import com.azure.core.http.HttpHeaders;
import com.azure.core.http.rest.PagedFlux;
import com.azure.core.http.rest.PagedResponseBase;
import com.azure.storage.blob.BlobAsyncClient;
import com.azure.storage.blob.BlobContainerAsyncClient;
import com.azure.storage.blob.BlobServiceAsyncClient;
import com.azure.storage.blob.models.BlobItem;
import com.azure.storage.blob.models.BlobItemProperties;
import com.azure.storage.blob.models.BlobProperties;

import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.conditions.ConditionContext;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.core.scheduler.model.TriggerState;
import io.kestra.core.utils.IdUtils;
import io.kestra.core.utils.TestsUtils;
import io.kestra.plugin.azure.storage.blob.abstracts.ActionInterface;
import io.kestra.plugin.azure.storage.blob.services.BlobService;

import jakarta.inject.Inject;
import reactor.core.publisher.Mono;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;

@KestraTest
class TriggerMaxFilesTest {
    @Inject
    private RunContextFactory runContextFactory;

    @Test
    void shouldFireBlobsBeyondMaxFilesOnLaterPollsWhenActionIsNone() throws Exception {
        var listed = new ArrayList<>(List.of(blobItem("a.csv"), blobItem("b.csv"), blobItem("c.csv")));
        var asyncClient = mock(BlobServiceAsyncClient.class);
        var containerClient = mock(BlobContainerAsyncClient.class);
        var blobClient = mock(BlobAsyncClient.class);
        var props = mock(BlobProperties.class);
        when(props.getBlobSize()).thenReturn(1L);
        when(asyncClient.getBlobContainerAsyncClient(anyString())).thenReturn(containerClient);
        when(containerClient.listBlobs(any())).thenAnswer(invocation -> pagedFlux(List.copyOf(listed)));
        when(containerClient.getBlobAsyncClient(anyString())).thenReturn(blobClient);
        when(blobClient.downloadToFile(anyString(), eq(true))).thenReturn(Mono.just(props));

        try (var mocked = mockStatic(BlobService.class)) {
            mocked.when(() -> BlobService.asyncClient(any(), any(), any(), any(), any(), any())).thenReturn(asyncClient);
            var trigger = Trigger.builder()
                .id("blob-" + IdUtils.create())
                .type(Trigger.class.getName())
                .connectionString(Property.ofValue("DefaultEndpointsProtocol=https;AccountName=dummy;AccountKey=dummy;EndpointSuffix=core.windows.net"))
                .container(Property.ofValue("container"))
                .action(Property.ofValue(ActionInterface.Action.NONE))
                .maxFiles(Property.ofValue(2))
                .interval(Duration.ofSeconds(10))
                .build();
            var context = TestsUtils.mockTrigger(runContextFactory, trigger);

            assertThat(firedBlobNames(trigger, context)).containsExactly("a.csv", "b.csv");
            assertThat(firedBlobNames(trigger, context)).containsExactly("c.csv");

            listed.add(blobItem("d.csv"));
            assertThat(firedBlobNames(trigger, context)).containsExactly("d.csv");
        }
    }

    @SuppressWarnings("unchecked")
    private static List<String> firedBlobNames(Trigger trigger, Map.Entry<ConditionContext, TriggerState> context) throws Exception {
        var execution = trigger.evaluate(context.getKey(), context.getValue().context());
        if (execution.isEmpty()) {
            return List.of();
        }
        var blobs = (List<Map<String, Object>>) execution.get().getTrigger().getVariables().get("blobs");
        return blobs.stream().map(blob -> (String) blob.get("name")).toList();
    }

    private static BlobItem blobItem(String name) {
        return new BlobItem()
            .setName(name)
            .setProperties(new BlobItemProperties()
                .setContentType("text/csv")
                .setETag("etag-" + name)
                .setLastModified(OffsetDateTime.parse("2026-12-01T00:00:00Z")));
    }

    private static PagedFlux<BlobItem> pagedFlux(List<BlobItem> items) {
        return new PagedFlux<>(() -> Mono.just(new PagedResponseBase<Void, BlobItem>(null, 200, new HttpHeaders(), items, null, null)));
    }
}
