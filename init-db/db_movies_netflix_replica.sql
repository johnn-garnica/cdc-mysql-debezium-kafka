CREATE DATABASE IF NOT EXISTS db_movies_netflix_replica;
USE db_movies_netflix_replica;

CREATE USER IF NOT EXISTS 'netflix'@'%' IDENTIFIED BY 'p4ssw0rd';

CREATE TABLE Movie (
  movieID  VARCHAR(8) PRIMARY KEY  NOT NULL,
  movieTitle VARCHAR(100) NOT NULL,
  releaseDate  DATE NOT NULL,
  originalLanguage  VARCHAR(100) DEFAULT NULL,
  link VARCHAR(50) DEFAULT NULL
);

CREATE TABLE Person (
  personID  VARCHAR(8) PRIMARY KEY  NOT NULL,
  name VARCHAR(100) NOT NULL,
  birthday  DATE NOT NULL
);

CREATE TABLE Participant (
	movieId VARCHAR(8) PRIMARY KEY NOT NULL,
  personId VARCHAR(8),
  participantRole VARCHAR(30),
    
  CONSTRAINT fk_movie_participant FOREIGN KEY (movieId) REFERENCES Movie (movieID),
  CONSTRAINT fk_movie_person FOREIGN KEY (personId) REFERENCES Person (personId)
);

CREATE TABLE Gender (
  genderId INTEGER PRIMARY KEY NOT NULL,
  name VARCHAR(100) NOT NULL
);                        

CREATE TABLE Movie_Gender (
  movieId varchar(8) PRIMARY KEY NOT NULL,
  genderId INTEGER,
  
  CONSTRAINT fk_Movie_Gender_Movie FOREIGN KEY (movieId) REFERENCES Movie (movieID),
	CONSTRAINT fk_Movie_Gender_Gender FOREIGN KEY (genderId) REFERENCES Gender (genderId)
);