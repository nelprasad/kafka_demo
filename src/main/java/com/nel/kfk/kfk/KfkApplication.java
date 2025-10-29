package com.nel.kfk.kfk;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafka;

@EnableKafka
@SpringBootApplication
public class KfkApplication {

	public static void main(String[] args) {
		SpringApplication.run(KfkApplication.class, args);
	}

}
