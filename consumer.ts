import { Kafka } from "kafkajs";

const kafka = new Kafka({
    clientId: 'email-worker',
    brokers: ['localhost:9092']
});

const consumer = kafka.consumer({ groupId: 'email-service-group' });

const run = async () => {
    await consumer.connect();
    await consumer.subscribe({ topic: 'newsletter-events', fromBeginning: true });

    console.log(`Worker de correos esperando mensajes...`);

    await consumer.run({
        eachMessage: async ({ topic, partition, message }) => {
            const data = JSON.parse(message.value!.toString());

            console.log(`Evento recibido para: ${data.email}`);

            await new Promise(resolve => setTimeout(resolve, 2000));

            console.log(`✅ Correo enviado simulado a ${data.email}\n`);
        }
    });
}

run().catch(console.error);