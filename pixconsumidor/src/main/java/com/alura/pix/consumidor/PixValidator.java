package com.alura.pix.consumidor;

import com.alura.pix.dto.PixDTO;
import com.alura.pix.dto.PixStatus;
import com.alura.pix.model.Key;
import com.alura.pix.model.Pix;
import com.alura.pix.repository.KeyRepository;
import com.alura.pix.repository.PixRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Slf4j
@Service
@RequiredArgsConstructor
public class PixValidator {

    private final KeyRepository keyRepository;
    private final PixRepository pixRepository;

    @KafkaListener(topics = "pix-topic", groupId = "grupo")
    public void processaPix(PixDTO pixDTO) {
        log.info("Pix recebido: {}", pixDTO.getIdentifier());

        Pix pix = pixRepository.findByIdentifier(pixDTO.getIdentifier());

        if (pix == null) {
            log.error("Pix nao encontrado no banco de dados: {}", pixDTO.getIdentifier());
            return;
        }

        Key origem = keyRepository.findByChave(pixDTO.getChaveOrigem());
        Key destino = keyRepository.findByChave(pixDTO.getChaveDestino());

        if (origem == null || destino == null) {
            pix.setStatus(PixStatus.ERRO);
            log.warn("Chave Pix invalida - Origem: {}, Destino: {}",
                    pixDTO.getChaveOrigem(), pixDTO.getChaveDestino());
        } else {
            pix.setStatus(PixStatus.PROCESSADO);
            log.info("Pix processado com sucesso: {}", pixDTO.getIdentifier());
        }

        pixRepository.save(pix);
    }
}
