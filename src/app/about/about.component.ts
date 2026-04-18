import { Component, OnInit } from '@angular/core';
import { CommonModule } from '@angular/common';
import { ImageService } from '../image.service';

@Component({
  selector: 'app-about',
  standalone: true,
  imports: [CommonModule],
  templateUrl: './about.component.html',
  styleUrls: ['./about.component.css']
})
export class AboutComponent implements OnInit {
  aboutImage: string = '';

  advantages = [
    {
      icon: 'fas fa-medal',
      title: 'PROFESSIONNALISME',
      description: 'Une équipe qualifiée et formée aux techniques les plus récentes'
    },
    {
      icon: 'fas fa-rocket',
      title: 'RAPIDITÉ',
      description: 'Intervention rapide et résultats immédiats pour votre satisfaction'
    },
    {
      icon: 'fas fa-star',
      title: 'QUALITÉ',
      description: 'Des prestations haut de gamme avec des produits écologiques'
    }
  ];

  constructor(private imageService: ImageService) {}

  ngOnInit(): void {
     this.aboutImage = this.imageService.getAboutImage();
  }
}
