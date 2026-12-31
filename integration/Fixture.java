import java.util.*;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;

// The fixture can only address the local test broker.
class Fixture {
  public static void main(String[] args) throws Exception {
    var props = new Properties();
    props.put("bootstrap.servers", "127.0.0.1:19092");
    try (var admin = Admin.create(props);
         var producer = new KafkaProducer<String,String>(props,new StringSerializer(),new StringSerializer());
         var input = new Scanner(System.in)) {
      while (input.hasNextLine()) {
        var command = input.nextLine().split(" ");
        var topic = command[1];
        if (!topic.startsWith("amr.test-")) throw new IllegalArgumentException(topic);
        switch (command[0]) {
          case "create" -> admin.createTopics(List.of(new NewTopic(topic,2,(short)1))).all().get();
          case "delete" -> admin.deleteTopics(List.of(topic)).all().get();
          case "send", "bench" -> {
            int count = Integer.parseInt(command[2]);
            var results = new ArrayList<java.util.concurrent.Future<RecordMetadata>>();
            for (int i=0; i<count; i++) {
              var value = command[0].equals("bench") ? System.currentTimeMillis()+" "+i : "update-"+i;
              results.add(producer.send(new ProducerRecord<>(topic,i%2,"robot-"+(i%2),value)));
              if(command[0].equals("bench") && i%10 == 9) Thread.sleep(10);
            }
            for (var result : results) result.get();
          }
          default -> throw new IllegalArgumentException(command[0]);
        }
        System.out.println("ok");
      }
    }
  }
}

