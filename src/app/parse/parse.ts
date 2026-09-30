import { Component, inject } from '@angular/core';
import { ActivatedRoute, RouterLink, RouterOutlet } from '@angular/router';
import { FormControl, FormGroup, ReactiveFormsModule } from '@angular/forms';
import { AllocatingService } from '../allocating.service';
import { Allocation } from '../allocation';

@Component({
  imports: [RouterLink, RouterOutlet, ReactiveFormsModule],
  selector: 'app-parse',
  styleUrl: './parse.scss',
  templateUrl: './parse.html',
})
export class Parse {
  route: ActivatedRoute = inject(ActivatedRoute);
  allocatingService: AllocatingService = inject(AllocatingService);
  allocation: Allocation | undefined;
  manualForm = new FormGroup({
    emails: new FormControl(''),
  });
  constructor() {
    const allocationId = Number(this.route.snapshot.params['id']);
    this.allocation = this.allocatingService.getAllocationById(allocationId);
  }

  submitManualAddresses() {
    this.allocatingService.submitEmailAddresses(
      this.manualForm.value.emails ?? '',
    );
  }
}
