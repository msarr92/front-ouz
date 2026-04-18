import { Component, OnInit } from '@angular/core';
import { CommonModule } from '@angular/common';
import { ImageService } from '../image.service';


interface Service {
  icon: string;
  title: string;
  description: string;
  features: string[];
  image: string;
  color: string;
}

@Component({
  selector: 'app-services',
  standalone: true,
  imports: [CommonModule],
  templateUrl: './services.component.html',
  styleUrls: ['./services.component.css']
})
export class ServicesComponent implements OnInit {
  services: Service[] = [];

  constructor(private imageService: ImageService) {}

  ngOnInit(): void {
    const serviceImages = this.imageService.getServiceImages();

    this.services = [
      {
        icon: 'fas fa-carpet',
        title: 'NETTOYAGE DE MOQUETTES',
        description: 'Nettoyage en profondeur de vos moquettes et tapis. Élimination des taches, acariens et allergènes.',
        features: ['Extraction à chaud', 'Anti-taches', 'Désinfection', 'Séchage rapide'],
        image: serviceImages.moquette,
        color: '#8b5cf6'
      },
      {
        icon: 'fas fa-couch',
        title: 'NETTOYAGE DE FAUTEUILS',
        description: 'Nettoyage professionnel de tous types de fauteuils et canapés (tissu, cuir, velours).',
        features: ['Nettoyage vapeur', 'Traitement cuir', 'Anti-acarien', 'Protection'],
        image: serviceImages.fauteuil,
        color: '#7c3aed'
      },
      {
        icon: 'fas fa-car',
        title: 'NETTOYAGE DE VOITURES',
        description: 'Nettoyage complet intérieur/extérieur de votre véhicule. Résultats impeccables.',
        features: ['Lavage haute pression', 'Nettoyage sièges', 'Vitres sans traces', 'Onglerie'],
        image: serviceImages.voiture,
        color: '#6d28d9'
      }
    ];
  }

  currentService = 0;

  nextService(): void {
    this.currentService = (this.currentService + 1) % this.services.length;
  }

  prevService(): void {
    this.currentService = (this.currentService - 1 + this.services.length) % this.services.length;
  }

  selectService(index: number): void {
    this.currentService = index;
  }

  scrollToContact(): void {
    const contactSection = document.getElementById('contact');
    if (contactSection) {
      contactSection.scrollIntoView({ behavior: 'smooth', block: 'start' });
    }
  }
}
