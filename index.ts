// PRODUCER.ts

import express from 'express';
import { Kafka } from 'kafkajs';

const app = express();
app.use(express.json());

// Kafka configuration
const kafka = new Kafka({
    clientId: 'api-app',
    brokers: ['localhost:9092']
});

const producer = kafka.producer();

const startProducer = async () => {
    try {
        await producer.connect();
        console.log(`✅ Producer conectado a Kafka!`)
    } catch (error) {
        console.error(`❌ Error conectado al producer: ${error}`)
    }
};

startProducer();

app.post('/subscribe', async (req, res) => {
    const { email } = req.body;

    try {
        await producer.send({
            topic: 'newsletter-events',
            messages: [
                { key: email, value: JSON.stringify({ email: email, date: new Date() })}
            ],
        });

        console.log(`🌟 Evento enviado para ${email}`);
        res.json({ status: 'OK', message: 'Suscripción en proceso.' });
    } catch (error) {
        console.error(`Error enviando mensaje: ${error}`);
        res.status(500).json({ error: 'Error interno' });
    }
});

app.listen(3000, () => console.log(`🔥 Server running on port: 3000`));